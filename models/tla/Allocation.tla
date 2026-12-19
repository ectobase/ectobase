---------------------------- MODULE Allocation ----------------------------
(***************************************************************************)
(* Cell-local capacity reservation and leadership fencing, as designed in *)
(* docs/specs/2026-12-19-ectobase-cell-allocation-fencing-design.md        *)
(* ("[af]"), sections 3, 4.4-4.8, 4.14-4.19.                               *)
(*                                                                         *)
(* Actors:                                                                 *)
(*  - scheduler processes (Scheds) with election tenures (fencing tokens);  *)
(*    a deposed process keeps sending until it exits;                      *)
(*  - the cell-apiserver: every write is a request whose admission and     *)
(*    commit are separate steps, so a request can stall between them;      *)
(*    commit is an etcd compare on the written key only;                   *)
(*  - HostAllocation records (one key per host name) and instances (one    *)
(*    key each), versioned per key (mod_revision; comparisons are per key only);                   *)
(*  - Hosts with UID incarnations (delete, recreate);                      *)
(*  - per physical host: a computelet session, its gate, the provider's    *)
(*    CreateMachine (which can outlive its caller), the journal of         *)
(*    uncertain operations, the inventory report;                          *)
(*  - a cell admin (Rogue) whose writes pass the same admission;          *)
(*  - the controller manager's forced release, central's deletion of a     *)
(*    copy, and an operator who removes foreign machines and resolves      *)
(*    uncertain operations.                                                *)
(*                                                                         *)
(* One resource dimension (CPU), demand 1 per instance. No NICs, no        *)
(* sibling exclusion, no entry cap, no restorePending, no takeBack.        *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets, TLC

CONSTANTS
    Hosts,        \* host names
    Insts,        \* instance copies (one per Machine; UIDs never repeat)
    Scheds,       \* scheduler process slots
    CapInit,      \* [Hosts -> Nat]: reported capacity at start
    MaxTerm,      \* bound on election transitions
    Faults,       \* budget of fault actions
    FaultKinds,   \* which faults are enabled: subset of {"abandon", "deletehost",
                  \* "rogue", "shrink", "timeout", "touch", "userdelete"}
    NoOp,         \* model value: "none"
    StartSteady,  \* start with every record created and cleared (else: no records)
    Mutation      \* "none", or one check dropped to validate the model (README)

ASSUME CapInit \in [Hosts -> Nat \ {0}]

VARIABLES
    leader, term, tenure,           \* election Lease and per-process tenure
    hostUID, nextUID, hostCap,      \* Hosts
    rec,                            \* HostAllocation/<h>
    inst,                           \* MachineInstance copies
    rev,                            \* unused (kept 0): versions are per key
    reqs,                           \* requests inside the cell-apiserver
    inv,                            \* Host.status.inventory (last report)
    sess, chk, call, prov, unres,   \* computelet session, gate, ERI call, provider, journal
    running,                        \* machines the runtime runs: [i, h]
    budget

vars == <<leader, term, tenure, hostUID, nextUID, hostCap, rec, inst, rev,
          reqs, inv, sess, chk, call, prov, unres, running, budget>>

NoEnt == [st |-> "none", rv |-> 0]
NoRec == [ex |-> FALSE, ver |-> 0, uid |-> 0, cap |-> 0, capHi |-> 0,
          quar |-> FALSE, nonce |-> 0, ents |-> [i \in Insts |-> NoEnt]]
NoInv == [uid |-> 0, nonce |-> 0, foreign |-> FALSE, unres |-> FALSE]

Sum(h) == Cardinality({i \in Insts : rec[h].ents[i].st # "none"})
Overcommitted(h) == Sum(h) > rec[h].cap
Retired(h) == rec[h].ex /\ hostUID[h] # rec[h].uid
Unbound(i) == inst[i].h = NoOp
BoundTo(i, h, u) == inst[i].h = h /\ inst[i].u = u
Alive(i) == ~inst[i].gone

(* A request; every field present so sets of requests compare. *)
Req(k, by, tok, i, h, u, rv, iv, c) ==
    [k |-> k, by |-> by, tok |-> tok, i |-> i, h |-> h, u |-> u, rv |-> rv,
     iv |-> iv, c |-> c, ph |-> "sent", own |-> TRUE, av |-> 0]

TypeOK ==
    /\ leader \in Scheds \cup {NoOp}
    /\ term \in 0..MaxTerm
    /\ tenure \in [Scheds -> 0..MaxTerm]
    /\ hostUID \in [Hosts -> Nat]
    /\ rec \in [Hosts -> [ex: BOOLEAN, ver: Nat, uid: Nat, cap: Nat, capHi: Nat,
                          quar: BOOLEAN, nonce: Nat,
                          ents: [Insts -> [st: {"none", "Reserved", "Bound"}, rv: Nat]]]]
    /\ running \subseteq [i: Insts, h: Hosts]
    /\ budget \in 0..Faults

UID0 == CHOOSE f \in [Hosts -> 1..Cardinality(Hosts)] :
            \A a, b \in Hosts : a # b => f[a] # f[b]
SteadyRec(h) == [NoRec EXCEPT !.ex = TRUE, !.ver = 1, !.uid = UID0[h], !.cap = CapInit[h],
                              !.capHi = CapInit[h], !.nonce = 1]

-----------------------------------------------------------------------------
Init ==
    /\ leader = CHOOSE s \in Scheds : TRUE
    /\ term = 1
    /\ tenure = [s \in Scheds |-> IF s = leader THEN 1 ELSE 0]
    /\ hostUID = UID0
    /\ nextUID = Cardinality(Hosts) + 1
    /\ hostCap = CapInit
    /\ rec = IF StartSteady THEN [h \in Hosts |-> SteadyRec(h)] ELSE [h \in Hosts |-> NoRec]
    /\ inst = [i \in Insts |-> [rv |-> 0, h |-> NoOp, u |-> 0, fin |-> FALSE,
                                del |-> FALSE, gone |-> FALSE]]
    /\ rev = 0
    /\ reqs = {}
    /\ inv = IF StartSteady THEN [h \in Hosts |-> [NoInv EXCEPT !.uid = UID0[h], !.nonce = 1]]
                             ELSE [h \in Hosts |-> NoInv]
    /\ sess = IF StartSteady THEN UID0 ELSE [h \in Hosts |-> 0]
    /\ chk = [h \in Hosts |-> NoOp]
    /\ call = [h \in Hosts |-> NoOp]
    /\ prov = [h \in Hosts |-> {}]
    /\ unres = [h \in Hosts |-> {}]
    /\ running = {}
    /\ budget = Faults

-----------------------------------------------------------------------------
(* Leadership (§3). A token is the tenure a process captured; it is valid *)
(* while the Lease still records that tenure.                             *)
TokenValid(r) == r.tok # 0 /\ leader = r.by /\ term = r.tok

Busy(s) == \E r \in reqs : r.by = s /\ r.tok = tenure[s] /\ r.own

\* Another process takes the Lease (or the Lease is recreated): a new tenure.
Elect(s) ==
    /\ term < MaxTerm
    /\ term' = term + 1
    /\ leader' = s
    /\ tenure' = [tenure EXCEPT ![s] = term + 1]
    /\ UNCHANGED <<hostUID, nextUID, hostCap, rec, inst, rev, reqs, inv, sess,
                   chk, call, prov, unres, running, budget>>

\* A cell admin (or any buggy client) writes whatever it likes, under the
\* same admission rules ([af] §4.18, Q2): no token, no client-side checks.
Rogue ==
    /\ "rogue" \in FaultKinds /\ budget > 0
    /\ budget' = budget - 1
    /\ \E i \in Insts, h \in Hosts :
         \/ reqs' = reqs \cup {Req("bind", "admin", 0, i, h, hostUID[h], inst[i].rv, 0, 0)}
         \/ reqs' = reqs \cup {Req("reserve", "admin", 0, i, h, 0, rec[h].ver, inst[i].rv, 0)}
         \/ reqs' = reqs \cup {Req("remove", "admin", 0, i, h, 0, rec[h].ver, 0, 0)}
         \/ reqs' = reqs \cup {Req("clear", "admin", 0, NoOp, h, 0, rec[h].ver, 0, 0)}
    /\ UNCHANGED <<leader, term, tenure, hostUID, nextUID, hostCap, rec, inst, rev,
                   inv, sess, chk, call, prov, unres, running>>

\* A deposed process notices (lock answer) and exits; its requests stay in flight.
Exit(s) ==
    /\ tenure[s] # 0
    /\ ~(leader = s /\ term = tenure[s])
    /\ tenure' = [tenure EXCEPT ![s] = 0]
    /\ UNCHANGED <<leader, term, hostUID, nextUID, hostCap, rec, inst, rev, reqs,
                   inv, sess, chk, call, prov, unres, running, budget>>

\* Client timeout: the sender stops waiting, the request lives on in the server.
Abandon(r) ==
    /\ budget > 0 /\ "abandon" \in FaultKinds /\ r \in reqs /\ r.own
    /\ reqs' = (reqs \ {r}) \cup {[r EXCEPT !.own = FALSE]}
    /\ budget' = budget - 1
    /\ UNCHANGED <<leader, term, tenure, hostUID, nextUID, hostCap, rec, inst, rev,
                   inv, sess, chk, call, prov, unres, running>>

-----------------------------------------------------------------------------
(* The scheduler's algorithm ([af] §4.4, §4.6, §4.7, §4.14, §4.15, §4.17). *)
(* Every decision is taken from an uncached read at send time; the request *)
(* may then be delayed arbitrarily.                                        *)
CanSend(s) == tenure[s] # 0 /\ ~Busy(s)
Send(s, r) ==
    /\ reqs' = reqs \cup {r}
    /\ UNCHANGED <<leader, term, tenure, hostUID, nextUID, hostCap, rec, inst, rev,
                   inv, sess, chk, call, prov, unres, running, budget>>

Bindable(h) == rec[h].ex /\ rec[h].uid = hostUID[h] /\ hostUID[h] # 0 /\ ~rec[h].quar
Candidate(h) == Bindable(h) /\ ~Overcommitted(h)
\* A reservation the instance can still be bound with.
Usable(i) == \E h \in Hosts : rec[h].ents[i] = [st |-> "Reserved", rv |-> inst[i].rv]

\* Evidence a quarantine clear needs (§4.5 Quarantine clear, §4.19).
AllocConsistent(h) ==
    \A i \in Insts : BoundTo(i, h, rec[h].uid) /\ Alive(i) => rec[h].ents[i].st # "none"
Evidence(h) ==
    /\ hostUID[h] = rec[h].uid
    /\ sess[h] = rec[h].uid                    \* the live Lease's session
    /\ inv[h].uid = rec[h].uid
    /\ (inv[h].nonce = rec[h].nonce \/ Mutation = "clearIgnoresNonce")  \* taken after this quarantine was set
    /\ ~inv[h].foreign
    /\ (~inv[h].unres \/ Mutation = "clearIgnoresUnresolved")
    /\ AllocConsistent(h)

Removable(i, h) ==
    LET e == rec[h].ents[i] IN
    \/ /\ e.st = "Reserved"
       /\ \/ inst[i].gone
          \/ (inst[i].rv # e.rv \/ Mutation = "removeIgnoresRv") /\ ~BoundTo(i, h, rec[h].uid)
    \/ /\ e.st = "Bound"
       /\ \/ inst[i].gone
          \/ ~BoundTo(i, h, rec[h].uid) /\ ~inst[i].fin
          \/ Retired(h) /\ ~inst[i].fin

SchedSend(s) ==
  /\ CanSend(s)
  /\ \/ \E h \in Hosts :            \* record lifecycle (§4.14, §4.17)
          /\ ~rec[h].ex /\ hostUID[h] # 0
          /\ Send(s, Req("create", s, tenure[s], NoOp, h, hostUID[h], 0, 0, hostCap[h]))
     \/ \E h \in Hosts :            \* capacity reconcile (§4.15)
          /\ rec[h].ex /\ rec[h].uid = hostUID[h] /\ rec[h].cap # hostCap[h]
          /\ Send(s, Req("capacity", s, tenure[s], NoOp, h, 0, rec[h].ver, 0, hostCap[h]))
     \/ \E h \in Hosts :            \* re-quarantine on a report event (§4.6)
          /\ rec[h].ex /\ ~rec[h].quar /\ inv[h].uid = rec[h].uid
          /\ inv[h].foreign \/ inv[h].unres
          /\ Send(s, Req("quarset", s, tenure[s], NoOp, h, 0, rec[h].ver, 0, 0))
     \/ \E h \in Hosts :            \* clear on evidence (§4.19)
          /\ rec[h].ex /\ rec[h].quar /\ Evidence(h)
          /\ Send(s, Req("clear", s, tenure[s], NoOp, h, 0, rec[h].ver, 0, 0))
     \/ \E h \in Hosts :            \* delete a retired, empty record (§4.14 step 4)
          /\ Retired(h) /\ Sum(h) = 0
          /\ Send(s, Req("delete", s, tenure[s], NoOp, h, 0, rec[h].ver, 0, 0))
     \/ \E i \in Insts, h \in Hosts :   \* step 5: reserve
          /\ Alive(i) /\ ~inst[i].del /\ Unbound(i) /\ ~Usable(i)
          /\ Candidate(h) /\ rec[h].ents[i].st = "none" /\ Sum(h) < rec[h].cap
          /\ Send(s, Req("reserve", s, tenure[s], i, h, 0, rec[h].ver, inst[i].rv, 0))
     \/ \E i \in Insts, h \in Hosts :   \* N3: re-reserve an unchanged demand
          /\ Alive(i) /\ ~inst[i].del /\ Unbound(i) /\ ~Usable(i)
          /\ Candidate(h) /\ rec[h].ents[i].st = "Reserved"
          /\ Send(s, Req("rereserve", s, tenure[s], i, h, 0, rec[h].ver, inst[i].rv, 0))
     \/ \E i \in Insts, h \in Hosts :   \* step 6: bind (also the new leader's adopt)
          /\ Alive(i) /\ ~inst[i].del /\ Unbound(i) /\ Bindable(h)
          /\ rec[h].ents[i] = [st |-> "Reserved", rv |-> inst[i].rv]
          /\ Send(s, Req("bind", s, tenure[s], i, h, rec[h].uid, inst[i].rv, 0, 0))
     \/ \E i \in Insts, h \in Hosts :   \* step 7: confirm
          /\ rec[h].ex /\ rec[h].ents[i].st = "Reserved" /\ BoundTo(i, h, rec[h].uid)
          /\ Send(s, Req("confirm", s, tenure[s], i, h, 0, rec[h].ver, 0, 0))
     \/ \E i \in Insts, h \in Hosts :   \* §4.6 void: the instance first
          /\ Alive(i) /\ Unbound(i) /\ ~Bindable(h)
          /\ rec[h].ents[i] = [st |-> "Reserved", rv |-> inst[i].rv]
          /\ Send(s, Req("void", s, tenure[s], i, NoOp, 0, inst[i].rv, 0, 0))
     \/ \E i \in Insts, h \in Hosts :   \* then the entry
          /\ rec[h].ex /\ Removable(i, h)
          /\ Send(s, Req("remove", s, tenure[s], i, h, 0, rec[h].ver, 0, 0))

-----------------------------------------------------------------------------
(* The cell-apiserver: admission, then commit ([af] §4.5).                 *)
(* CAS writes carry the client's resourceVersion: admission and commit     *)
(* both compare it with the stored key, so any change in between is a 409. *)
(* Non-CAS writes (finalizer add/remove) re-run admission when their key   *)
(* changed between admission and commit (GuaranteedUpdate's retry).       *)
Fenced(r) == r.by \in Scheds
KeyVer(r) == IF r.k \in {"bind", "void", "fadd", "frelease"} THEN inst[r.i].rv ELSE rec[r.h].ver
CAS(r) == r.k \notin {"fadd", "frelease", "create"}

Admissible(r) ==
  CASE r.k = "create" ->
         /\ ~rec[r.h].ex /\ hostUID[r.h] = r.u /\ r.u # 0
    [] r.k = "capacity" ->
         /\ rec[r.h].ex /\ hostUID[r.h] = rec[r.h].uid /\ r.c = hostCap[r.h]
    [] r.k = "quarset" -> rec[r.h].ex
    [] r.k = "clear" -> rec[r.h].ex /\ rec[r.h].quar /\ Evidence(r.h)
    [] r.k = "delete" -> Retired(r.h) /\ Sum(r.h) = 0
    [] r.k = "reserve" ->
         /\ rec[r.h].ex /\ ~rec[r.h].quar
         /\ (Sum(r.h) + 1 <= rec[r.h].cap \/ Mutation = "reserveIgnoresCapacity")  \* also excludes Overcommitted
         /\ rec[r.h].ents[r.i].st = "none"
         /\ hostUID[r.h] = rec[r.h].uid
         /\ Alive(r.i) /\ Unbound(r.i) /\ inst[r.i].rv = r.iv
    [] r.k = "rereserve" ->
         /\ rec[r.h].ex /\ ~rec[r.h].quar /\ ~Overcommitted(r.h)
         /\ rec[r.h].ents[r.i].st = "Reserved"
         /\ hostUID[r.h] = rec[r.h].uid
         /\ Alive(r.i) /\ Unbound(r.i) /\ inst[r.i].rv = r.iv
    [] r.k = "bind" ->                             \* B-bind
         /\ Alive(r.i) /\ Unbound(r.i)
         /\ (hostUID[r.h] = r.u \/ Mutation = "bindIgnoresHostUID")
         /\ rec[r.h].ex /\ rec[r.h].uid = r.u /\ ~rec[r.h].quar
         /\ (rec[r.h].ents[r.i] = [st |-> "Reserved", rv |-> inst[r.i].rv]
             \/ Mutation = "bindIgnoresEntry")
    [] r.k = "confirm" ->
         /\ rec[r.h].ex /\ rec[r.h].ents[r.i].st = "Reserved"
         /\ BoundTo(r.i, r.h, rec[r.h].uid)
    [] r.k = "void" -> Alive(r.i)
    [] r.k = "remove" -> rec[r.h].ex /\ Removable(r.i, r.h)
    [] r.k = "fadd" ->                             \* F-add
         /\ Alive(r.i) /\ BoundTo(r.i, r.h, r.u) /\ (hostUID[r.h] = r.u \/ Mutation = "fAddIgnoresUID")
    [] r.k = "frelease" ->                         \* F-release
         /\ Alive(r.i) /\ BoundTo(r.i, r.h, r.u) /\ hostUID[r.h] # r.u

Drop(r) == reqs' = reqs \ {r}

Admit(r) ==
    /\ r \in reqs /\ r.ph = "sent"
    /\ IF /\ (Fenced(r) => TokenValid(r))
          /\ (CAS(r) => KeyVer(r) = r.rv)
          /\ Admissible(r)
       THEN reqs' = (reqs \ {r}) \cup {[r EXCEPT !.ph = "adm", !.av = KeyVer(r)]}
       ELSE Drop(r)                                \* 403 / 409 / 422
    /\ UNCHANGED <<leader, term, tenure, hostUID, nextUID, hostCap, rec, inst, rev,
                   inv, sess, chk, call, prov, unres, running, budget>>

NewRec(r) ==
    [ex |-> TRUE, ver |-> rec[r.h].ver + 1, uid |-> r.u, cap |-> r.c, capHi |-> r.c,
     quar |-> Mutation # "createUnquarantined", nonce |-> rec[r.h].nonce + 1,
     ents |-> [i \in Insts |-> NoEnt]]

SetEnt(h, i, e) == [rec[h] EXCEPT !.ents[i] = e, !.ver = @ + 1]

Apply(r) ==
  CASE r.k = "create" ->
         /\ rec' = [rec EXCEPT ![r.h] = NewRec(r)]
         /\ UNCHANGED inst
    [] r.k = "capacity" ->
         /\ rec' = [rec EXCEPT ![r.h].cap = r.c, ![r.h].ver = @ + 1,
                               ![r.h].capHi = IF r.c > @ THEN r.c ELSE @]
         /\ UNCHANGED inst
    [] r.k = "quarset" ->
         /\ rec' = [rec EXCEPT ![r.h].quar = TRUE, ![r.h].nonce = @ + 1, ![r.h].ver = @ + 1]
         /\ UNCHANGED inst
    [] r.k = "clear" ->
         /\ rec' = [rec EXCEPT ![r.h].quar = FALSE, ![r.h].ver = @ + 1]
         /\ UNCHANGED inst
    [] r.k = "delete" ->
         /\ rec' = [rec EXCEPT ![r.h] = [NoRec EXCEPT !.ver = rec[r.h].ver + 1, !.nonce = rec[r.h].nonce]]
         /\ UNCHANGED inst
    [] r.k = "reserve" ->
         /\ rec' = [rec EXCEPT ![r.h] = SetEnt(r.h, r.i, [st |-> "Reserved", rv |-> r.iv])]
         /\ UNCHANGED inst
    [] r.k = "rereserve" ->
         /\ rec' = [rec EXCEPT ![r.h] = SetEnt(r.h, r.i, [st |-> "Reserved", rv |-> r.iv])]
         /\ UNCHANGED inst
    [] r.k = "confirm" ->
         /\ rec' = [rec EXCEPT ![r.h] = SetEnt(r.h, r.i, [st |-> "Bound", rv |-> rec[r.h].ents[r.i].rv])]
         /\ UNCHANGED inst
    [] r.k = "remove" ->
         /\ rec' = [rec EXCEPT ![r.h] = SetEnt(r.h, r.i, NoEnt)]
         /\ UNCHANGED inst
    [] r.k = "bind" ->
         /\ inst' = [inst EXCEPT ![r.i].h = r.h, ![r.i].u = r.u, ![r.i].rv = @ + 1]
         /\ UNCHANGED rec
    [] r.k = "void" ->
         /\ inst' = [inst EXCEPT ![r.i].rv = @ + 1]
         /\ UNCHANGED rec
    [] r.k = "fadd" ->
         /\ inst' = [inst EXCEPT ![r.i].fin = TRUE, ![r.i].rv = @ + 1]
         /\ UNCHANGED rec
    [] r.k = "frelease" ->
         /\ inst' = [inst EXCEPT ![r.i].fin = FALSE, ![r.i].rv = @ + 1]
         /\ UNCHANGED rec

Commit(r) ==
    /\ r \in reqs /\ r.ph = "adm"
    /\ \/ /\ CAS(r) /\ KeyVer(r) # r.rv            \* the etcd compare fails: 409
          /\ Drop(r)
          /\ UNCHANGED <<rec, inst, rev>>
       \/ /\ ~CAS(r) /\ r.k # "create" /\ KeyVer(r) # r.av   \* retry: admission again
          /\ reqs' = (reqs \ {r}) \cup {[r EXCEPT !.ph = "sent"]}
          /\ UNCHANGED <<rec, inst, rev>>
       \/ /\ r.k = "create" /\ rec[r.h].ex            \* AlreadyExists
          /\ Drop(r)
          /\ UNCHANGED <<rec, inst, rev>>
       \/ /\ (CAS(r) => KeyVer(r) = r.rv)
          /\ (~CAS(r) /\ r.k # "create" => KeyVer(r) = r.av)
          /\ (r.k = "create" => ~rec[r.h].ex)
          /\ Apply(r)
          /\ UNCHANGED rev
          /\ Drop(r)
    /\ UNCHANGED <<leader, term, tenure, hostUID, nextUID, hostCap, inv, sess, chk,
                   call, prov, unres, running, budget>>

-----------------------------------------------------------------------------
(* Hosts: an admin deletes a Host, the computelet's heartbeat recreates it  *)
(* with a new UID (§4.14); the reported capacity shrinks (§4.15).          *)
DeleteHost(h) ==
    /\ budget > 0 /\ "deletehost" \in FaultKinds /\ hostUID[h] # 0
    /\ hostUID' = [hostUID EXCEPT ![h] = 0]
    /\ inv' = [inv EXCEPT ![h] = NoInv]             \* the status goes with the object
    /\ budget' = budget - 1
    /\ UNCHANGED <<leader, term, tenure, nextUID, hostCap, rec, inst, rev, reqs, sess,
                   chk, call, prov, unres, running>>

\* The computelet's heartbeat applies its Host again: a new incarnation.
RecreateHost(h) ==
    /\ hostUID[h] = 0
    /\ hostUID' = [hostUID EXCEPT ![h] = nextUID]
    /\ nextUID' = nextUID + 1
    /\ UNCHANGED <<leader, term, tenure, hostCap, rec, inst, rev, reqs, inv, sess, chk,
                   call, prov, unres, running, budget>>

Shrink(h) ==
    /\ budget > 0 /\ "shrink" \in FaultKinds /\ hostCap[h] > 1
    /\ hostCap' = [hostCap EXCEPT ![h] = @ - 1]
    /\ budget' = budget - 1
    /\ UNCHANGED <<leader, term, tenure, hostUID, nextUID, rec, inst, rev, reqs, inv,
                   sess, chk, call, prov, unres, running>>

\* The broker delivers a spec change to an unbound copy: its rv moves (§4.16).
Touch(i) ==
    /\ budget > 0 /\ "touch" \in FaultKinds /\ Alive(i) /\ Unbound(i)
    /\ inst' = [inst EXCEPT ![i].rv = @ + 1]
    /\ UNCHANGED rev
    /\ budget' = budget - 1
    /\ UNCHANGED <<leader, term, tenure, hostUID, nextUID, hostCap, rec, reqs, inv,
                   sess, chk, call, prov, unres, running>>

-----------------------------------------------------------------------------
(* Central and the controller manager.                                     *)
\* A copy bound to a replaced incarnation is recovered: central deletes it (§4.21).
CentralDelete(i) ==
    /\ Alive(i) /\ ~inst[i].del /\ inst[i].h # NoOp /\ hostUID[inst[i].h] # inst[i].u
    /\ inst' = [inst EXCEPT ![i].del = TRUE, ![i].rv = @ + 1]
    /\ UNCHANGED rev
    /\ UNCHANGED <<leader, term, tenure, hostUID, nextUID, hostCap, rec, reqs, inv,
                   sess, chk, call, prov, unres, running, budget>>

\* A Machine deleted by its user (a fault: bounded).
UserDelete(i) ==
    /\ budget > 0 /\ "userdelete" \in FaultKinds /\ Alive(i) /\ ~inst[i].del
    /\ inst' = [inst EXCEPT ![i].del = TRUE, ![i].rv = @ + 1]
    /\ UNCHANGED rev
    /\ budget' = budget - 1
    /\ UNCHANGED <<leader, term, tenure, hostUID, nextUID, hostCap, rec, reqs, inv,
                   sess, chk, call, prov, unres, running>>

\* Deletion completes once no finalizer holds the copy.
Gone(i) ==
    /\ Alive(i) /\ inst[i].del /\ ~inst[i].fin
    /\ inst' = [inst EXCEPT ![i].gone = TRUE, ![i].rv = @ + 1]
    /\ UNCHANGED rev
    /\ UNCHANGED <<leader, term, tenure, hostUID, nextUID, hostCap, rec, reqs, inv,
                   sess, chk, call, prov, unres, running, budget>>

CMRelease(i) ==
    /\ Alive(i) /\ inst[i].fin /\ inst[i].h # NoOp /\ hostUID[inst[i].h] # inst[i].u
    /\ ~\E r \in reqs : r.k = "frelease" /\ r.i = i
    /\ reqs' = reqs \cup {Req("frelease", "cm", 0, i, inst[i].h, inst[i].u, 0, 0, 0)}
    /\ UNCHANGED <<leader, term, tenure, hostUID, nextUID, hostCap, rec, inst, rev,
                   inv, sess, chk, call, prov, unres, running, budget>>

-----------------------------------------------------------------------------
(* The computelet of physical host h (§4.8, §4.19).                         *)
\* On a UID change the session stops initiating work, quiesces (its ERI call
\* returns or times out into the journal), and exits; the next one starts.
SessionEnd(h) ==
    /\ sess[h] # 0 /\ hostUID[h] # sess[h] /\ (call[h] = NoOp \/ Mutation = "noQuiescence")
    /\ call' = [call EXCEPT ![h] = NoOp]       \* (a no-op unless the mutation dropped quiescence)
    /\ sess' = [sess EXCEPT ![h] = 0]
    /\ chk' = [chk EXCEPT ![h] = NoOp]
    /\ UNCHANGED <<leader, term, tenure, hostUID, nextUID, hostCap, rec, inst, rev,
                   reqs, inv, prov, unres, running, budget>>

SessionStart(h) ==
    /\ sess[h] = 0 /\ hostUID[h] # 0
    /\ sess' = [sess EXCEPT ![h] = hostUID[h]]
    /\ UNCHANGED <<leader, term, tenure, hostUID, nextUID, hostCap, rec, inst, rev,
                   reqs, inv, chk, call, prov, unres, running, budget>>

Own(i, h) == Alive(i) /\ sess[h] # 0 /\ BoundTo(i, h, sess[h])

\* F-add, through admission.
AddFinalizer(h, i) ==
    /\ Own(i, h) /\ ~inst[i].del /\ ~inst[i].fin /\ hostUID[h] = sess[h]
    /\ ~\E r \in reqs : r.k = "fadd" /\ r.i = i
    /\ reqs' = reqs \cup {Req("fadd", h, 0, i, h, sess[h], 0, 0, 0)}
    /\ UNCHANGED <<leader, term, tenure, hostUID, nextUID, hostCap, rec, inst, rev,
                   inv, sess, chk, call, prov, unres, running, budget>>

\* The gate (§4.8): finalizer first, then the uncached Host and record reads.
GatePasses(h, i) ==
    /\ hostUID[h] = sess[h]
    /\ rec[h].ex /\ rec[h].uid = sess[h]
    /\ rec[h].ents[i].st # "none"
    /\ ~rec[h].quar
    /\ ~Overcommitted(h)

GateCheck(h, i) ==
    /\ Own(i, h) /\ ~inst[i].del /\ inst[i].fin
    /\ chk[h] = NoOp /\ call[h] = NoOp
    /\ [i |-> i, h |-> h] \notin running /\ i \notin prov[h]
    /\ GatePasses(h, i)
    /\ chk' = [chk EXCEPT ![h] = i]
    /\ UNCHANGED <<leader, term, tenure, hostUID, nextUID, hostCap, rec, inst, rev,
                   reqs, inv, sess, call, prov, unres, running, budget>>

\* CreateMachine: the journal intent, then the call; the provider runs it.
CallCreate(h) ==
    /\ chk[h] # NoOp
    /\ call' = [call EXCEPT ![h] = chk[h]]
    /\ prov' = [prov EXCEPT ![h] = @ \cup {chk[h]}]
    /\ chk' = [chk EXCEPT ![h] = NoOp]
    /\ UNCHANGED <<leader, term, tenure, hostUID, nextUID, hostCap, rec, inst, rev,
                   reqs, inv, sess, unres, running, budget>>

\* The provider finishes a create, answered or not.
ProvDone(h, i) ==
    /\ i \in prov[h]
    /\ prov' = [prov EXCEPT ![h] = @ \ {i}]
    /\ running' = running \cup {[i |-> i, h |-> h]}
    /\ call' = [call EXCEPT ![h] = IF @ = i THEN NoOp ELSE @]
    /\ UNCHANGED <<leader, term, tenure, hostUID, nextUID, hostCap, rec, inst, rev,
                   reqs, inv, sess, chk, unres, budget>>

\* The call's deadline passes: the journal records it Uncertain.
CallTimeout(h) ==
    /\ budget > 0 /\ "timeout" \in FaultKinds /\ call[h] # NoOp
    /\ unres' = [unres EXCEPT ![h] = @ \cup {call[h]}]
    /\ call' = [call EXCEPT ![h] = NoOp]
    /\ budget' = budget - 1
    /\ UNCHANGED <<leader, term, tenure, hostUID, nextUID, hostCap, rec, inst, rev,
                   reqs, inv, sess, chk, prov, running>>

\* Delete of an own copy: stop the machine (ungated), drop the finalizer.
Teardown(h, i) ==
    /\ Own(i, h) /\ inst[i].del /\ inst[i].fin /\ call[h] = NoOp /\ i \notin prov[h]
    /\ running' = running \ {[i |-> i, h |-> h]}
    /\ inst' = [inst EXCEPT ![i].fin = FALSE, ![i].rv = @ + 1]
    /\ UNCHANGED rev
    /\ chk' = [chk EXCEPT ![h] = IF @ = i THEN NoOp ELSE @]
    /\ UNCHANGED <<leader, term, tenure, hostUID, nextUID, hostCap, rec, reqs, inv,
                   sess, call, prov, unres, budget>>

Explained(m) ==
    /\ Alive(m.i)
    /\ rec[m.h].ex /\ rec[m.h].uid = sess[m.h]
    /\ BoundTo(m.i, m.h, sess[m.h])
    /\ rec[m.h].ents[m.i].st # "none"

\* The inventory pass, written to Host status with the record's nonce. An
\* uncertain create whose machine is now listed resolves as present.
Report(h) ==
    LET u == sess[h]
        resolved == {i \in unres[h] : [i |-> i, h |-> h] \in running}
        left == unres[h] \ resolved
        new == [uid |-> u,
                nonce |-> IF rec[h].ex /\ rec[h].uid = u THEN rec[h].nonce ELSE 0,
                foreign |-> \E m \in running : m.h = h /\ ~Explained(m),
                unres |-> left # {}]
    IN /\ u # 0 /\ hostUID[h] = u
       /\ (inv[h] # new \/ resolved # {})
       /\ inv' = [inv EXCEPT ![h] = new]
       /\ unres' = [unres EXCEPT ![h] = left]
       /\ UNCHANGED <<leader, term, tenure, hostUID, nextUID, hostCap, rec, inst, rev,
                      reqs, sess, chk, call, prov, running, budget>>

\* The operator: removes a foreign machine; resolves an uncertain create
\* after making sure (restarting the provider kills the outstanding create).
OpRemoveForeign(h) ==
    \E m \in running :
       /\ m.h = h /\ ~Explained(m) /\ sess[h] # 0
       /\ ~(Alive(m.i) /\ BoundTo(m.i, h, hostUID[h]))
       /\ running' = running \ {m}
       /\ UNCHANGED <<leader, term, tenure, hostUID, nextUID, hostCap, rec, inst, rev,
                      reqs, inv, sess, chk, call, prov, unres, budget>>

OpResolve(h) ==
    /\ unres[h] # {}
    /\ prov' = [prov EXCEPT ![h] = @ \ unres[h]]
    /\ unres' = [unres EXCEPT ![h] = {}]
    /\ UNCHANGED <<leader, term, tenure, hostUID, nextUID, hostCap, rec, inst, rev,
                   reqs, inv, sess, chk, call, running, budget>>

-----------------------------------------------------------------------------
Faulty ==
    \/ \E s \in Scheds : Elect(s)
    \/ \E r \in reqs : Abandon(r)
    \/ \E h \in Hosts : DeleteHost(h) \/ Shrink(h) \/ CallTimeout(h)
    \/ \E i \in Insts : Touch(i) \/ UserDelete(i)
    \/ Rogue

Correct ==
    \/ \E s \in Scheds : Exit(s) \/ SchedSend(s)
    \/ \E r \in reqs : Admit(r) \/ Commit(r)
    \/ \E i \in Insts : CentralDelete(i) \/ Gone(i) \/ CMRelease(i)
    \/ \E h \in Hosts :
         \/ RecreateHost(h) \/ SessionEnd(h) \/ SessionStart(h) \/ CallCreate(h) \/ Report(h)
         \/ OpRemoveForeign(h) \/ OpResolve(h)
         \/ \E i \in Insts : AddFinalizer(h, i) \/ GateCheck(h, i) \/ ProvDone(h, i)
                             \/ Teardown(h, i)

Next == Faulty \/ Correct

LeaderSends == \E s \in Scheds : leader = s /\ tenure[s] = term /\ SchedSend(s)

Fairness ==
    /\ WF_vars(LeaderSends)
    /\ \A s \in Scheds : WF_vars(Exit(s))
    /\ WF_vars(\E r \in reqs : Admit(r))
    /\ WF_vars(\E r \in reqs : Commit(r))
    /\ \A i \in Insts : WF_vars(CentralDelete(i)) /\ WF_vars(Gone(i)) /\ WF_vars(CMRelease(i))
    /\ \A h \in Hosts :
         /\ WF_vars(RecreateHost(h)) /\ WF_vars(SessionEnd(h)) /\ WF_vars(SessionStart(h)) /\ WF_vars(CallCreate(h))
         /\ WF_vars(Report(h)) /\ WF_vars(OpRemoveForeign(h)) /\ WF_vars(OpResolve(h))
         /\ WF_vars(\E i \in Insts : AddFinalizer(h, i) \/ GateCheck(h, i) \/ Teardown(h, i))
         /\ \A i \in Insts : WF_vars(ProvDone(h, i))

Spec == Init /\ [][Next]_vars
FairSpec == Spec /\ Fairness

-----------------------------------------------------------------------------
(* Safety properties.                                                       *)

\* (1) An instance runs on at most one host; its binding never moves host to
\* host without an unbind (hvadmission I3: unset -> {H,u} only here).
AtMostOneMachine ==
    \A i \in Insts : Cardinality({m \in running : m.i = i}) <= 1
BindingNeverMoves ==
    [][\A i \in Insts : inst[i].h # NoOp => inst'[i].h = inst[i].h /\ inst'[i].u = inst[i].u]_vars

\* (2) Capacity: entries never exceed effective capacity, except after a
\* shrink (Overcommitted); and no write adds an entry to a full record.
CapacityHolds ==
    \A h \in Hosts : rec[h].ex => (Sum(h) <= rec[h].cap \/ Sum(h) <= rec[h].capHi)
NoAdmitOverCapacity ==
    [][\A h \in Hosts :
         rec'[h].ex /\ rec[h].ex /\ rec'[h].uid = rec[h].uid /\ Sum(h)' > Sum(h)
            => Sum(h)' <= rec'[h].cap /\ ~rec[h].quar]_vars

\* (3) No reservation is released while an admitted bind could still commit
\* against it.
NoPrematureRelease ==
    \A r \in reqs :
        r.k = "bind" /\ r.ph = "adm" /\ Alive(r.i) /\ Unbound(r.i) /\ inst[r.i].rv = r.rv
           => rec[r.h].ents[r.i] = [st |-> "Reserved", rv |-> r.rv]

\* (3b) Every binding to a Host's current incarnation is backed by an entry
\* of that incarnation's record.
BindingHasEntry ==
    \A i \in Insts :
        Alive(i) /\ inst[i].h # NoOp /\ hostUID[inst[i].h] = inst[i].u
           => /\ rec[inst[i].h].ex /\ rec[inst[i].h].uid = inst[i].u
              /\ rec[inst[i].h].ents[i].st # "none"

\* (4) Nothing executes on a host, under a cleared record of its current
\* incarnation, that the record does not account for; or the inventory has
\* not reported yet. A machine is accounted for iff its copy is bound to the
\* current incarnation and has an entry.
Accounted(m) ==
    /\ Alive(m.i) /\ BoundTo(m.i, m.h, hostUID[m.h])
    /\ rec[m.h].ents[m.i].st # "none"
NoUnaccountedExecution ==
    \A m \in running :
        rec[m.h].ex /\ rec[m.h].uid = hostUID[m.h] /\ ~rec[m.h].quar
           => Accounted(m) \/ (\E r \in reqs : r.k = "quarset" /\ r.h = m.h) \/ inv[m.h].foreign

\* (4b) The strict form: a cleared, current record accounts for every machine.
StrictNoUnaccountedExecution ==
    \A m \in running :
        rec[m.h].ex /\ rec[m.h].uid = hostUID[m.h] /\ ~rec[m.h].quar => Accounted(m)

\* (5) A recreated Host never inherits: a record's entries never back a
\* binding to another incarnation of its host.
NoInheritance ==
    \A h \in Hosts, i \in Insts :
        rec[h].ex /\ rec[h].ents[i].st # "none" /\ inst[i].h = h /\ Alive(i)
           => inst[i].u = rec[h].uid

\* [af] §4.5 F-add, "stable in the needed direction: once H's UID # u, no hold
\* on a u copy can ever be added again" (and §4.6 item 5, "a retired record
\* therefore never gains a hold").
NoHoldAddedAfterRetirement ==
    [][\A i \in Insts :
         ~inst[i].fin /\ inst'[i].fin => hostUID[inst[i].h] = inst[i].u]_vars

\* [af] §4.8 Stability: "While the finalizer is on the copy, the entry cannot
\* be removed."
NoEntryRemovedUnderHold ==
    [][\A h \in Hosts, i \in Insts :
         rec[h].ex /\ rec'[h].ex /\ rec[h].ents[i].st # "none" /\ rec'[h].ents[i].st = "none"
            => ~inst[i].fin]_vars

\* The scheduler-facing restatement of [af] §4.6 item 4: no bind commits
\* against a quarantined record.
NoBindCommitIntoQuarantine ==
    [][\A i \in Insts :
         inst[i].h = NoOp /\ inst'[i].h # NoOp
            => ~rec[inst'[i].h].quar]_vars

-----------------------------------------------------------------------------
(* Liveness: once faults stop, every copy is eventually placed on its       *)
(* host's current incarnation (or gone), and no entry is left that its copy *)
(* does not use.                                                            *)
Placed(i) ==
    \/ inst[i].gone
    \/ /\ inst[i].h # NoOp /\ hostUID[inst[i].h] = inst[i].u
       /\ rec[inst[i].h].ents[i].st = "Bound"
Settled ==
    /\ \A i \in Insts : Placed(i)
    /\ \A h \in Hosts, i \in Insts :
          rec[h].ents[i].st # "none" => Alive(i) /\ BoundTo(i, h, rec[h].uid)
EventuallySettled == <>[]Settled

\* Every pending copy eventually binds, if any host could take it.
EveryInstanceEventuallyPlaced == \A i \in Insts : <>Placed(i)
\* Orphan reservations are eventually released.
OrphansReleased ==
    \A h \in Hosts, i \in Insts :
        (rec[h].ents[i].st = "Reserved" /\ ~Alive(i)) ~> (rec[h].ents[i].st = "none")

=============================================================================
