--------------------------- MODULE SubjectRecord ---------------------------
(***************************************************************************)
(* One subject in the record of an assignment (Level = "central") or of an *)
(* execution (Level = "cell"): when it is recorded, when its grant exists, *)
(* and when its entry may go. M5 plan 10.12 and 10.13; contracts note 2.1, 2.3, 2.5, *)
(* 6 and the tombstone rule of 1.2. Delegation.tla has the whole protocol  *)
(* and takes these steps as one each; here they are apart.                 *)
(*                                                                         *)
(* Three objects, with no write across two of them:                        *)
(*   P     the parent: central's assignment, or the assignment copy in the *)
(*         cell. gen (the epoch N, or N+k), fz (the freeze: Revoking, or   *)
(*         fenceReason), rec (the entry: the subject's epoch, 0 for none)  *)
(*         and ph (in the cell: the phase that the broker writes);         *)
(*   G[g]  the subject's grant, at one name per gen, with the provider's   *)
(*         finalizer and FinalizerDelegation;                              *)
(*   F[g]  the Fence of gen g, made from the record.                       *)
(* Epochs are those of the subject. In central one stands for a whole      *)
(* range, so holding it is having an active delegation. The controllers    *)
(* remember nothing: every step is decided on the objects, so a restart is *)
(* no step. What a deposed controller sent may still land: a create that   *)
(* was admitted (late), a delete by name (dels), a library's call (pub,    *)
(* rel).                                                                   *)
(***************************************************************************)
EXTENDS Integers, FiniteSets

CONSTANTS Level,      \* "central" or "cell"
          MaxG, MaxE, \* gens and epochs
          Rules,      \* "sweep" (10.13.9), "fencedEntryGoes" (10.13.10)
          Mutation
ASSUME /\ Level \in {"central", "cell"} /\ Rules \subseteq {"sweep", "fencedEntryGoes"}
       /\ Mutation \in {"none", "noTombstone", "dropWhenAbsent", "dropByName",
                        "finalizerLate", "dropUnconditional", "brokerOverwrites"}

VARIABLES P, G, F, B,
          want,  \* the spec asks for the subject
          ctr,   \* the last epoch taken
          late,  \* admitted writes that have not committed
          dels,  \* gens whose grant a delete was sent for
          pub, rel  \* the epochs a Publish (Delegate, Commit), a release was sent for
vars == <<P, G, F, B, want, ctr, late, dels, pub, rel>>

Mut(m) == Mutation = m
Cell == Level = "cell"
Gens == 1..MaxG
Epochs == 1..MaxE
Max(x, y) == IF x > y THEN x ELSE y
NoGrant == [st |-> "none", e |-> 0, prov |-> FALSE, fin |-> FALSE]
Live(e) == [st |-> "live", e |-> e, prov |-> ~Mut("finalizerLate"), fin |-> TRUE]

Init ==
    /\ P = [gen |-> 1, fz |-> FALSE, rec |-> 0, taken |-> 0, ph |-> "Active"]
    /\ G = [g \in Gens |-> NoGrant] /\ F = [g \in Gens |-> [st |-> "none", n |-> 0]]
    /\ B = [wm |-> 0, hold |-> {}, tomb |-> {}, known |-> {}]
    /\ want = TRUE /\ ctr = 0 /\ late = {} /\ dels = {} /\ pub = {} /\ rel = {}

cur == P.gen
Mine(g) == g = cur /\ P.rec # 0 /\ G[g].e = P.rec  \* the entry's own grant, by epoch
-----------------------------------------------------------------------------
(* The spec, the broker, the controller of the parent.                      *)

\* The subject is removed, or added again.
Want == /\ want' = ~want /\ (want \/ ctr < MaxE)
        /\ UNCHANGED <<P, G, F, B, ctr, late, dels, pub, rel>>

\* An entry before the grant. A new epoch; in the cell also the same one again,
\* when the same base grant is still there. P.taken: the epoch taken in this gen.
Record(e) ==
    /\ want /\ P.rec = 0 /\ ~P.fz /\ P.ph = "Active"
    /\ e = ctr + 1 \/ (Cell /\ e = P.taken /\ e # 0)
    /\ P' = [P EXCEPT !.rec = e, !.taken = e] /\ ctr' = Max(ctr, e)
    /\ UNCHANGED <<G, F, B, want, late, dels, pub, rel>>

\* The grant is made from the record: admission reads the parent live. In the
\* cell not for a frozen epoch. The same create makes the grant of an entry
\* that never got one, so that it can be released.
MayCreate == P.rec # 0 /\ (Cell => ~P.fz)
Create ==
    /\ MayCreate /\ G[cur].st = "none"
    /\ G' = [G EXCEPT ![cur] = Live(P.rec)]
    /\ UNCHANGED <<P, F, B, want, ctr, late, dels, pub, rel>>
AdmitCreate ==
    /\ MayCreate
    /\ late' = late \cup {[k |-> "create", g |-> cur, e |-> P.rec, p |-> P]} /\ late' # late
    /\ Cardinality(late) < 2
    /\ UNCHANGED <<P, G, F, B, want, ctr, dels, pub, rel>>
CommitCreate ==  \* the name is free, or AlreadyExists
    \E w \in late :
        /\ w.k = "create" /\ late' = late \ {w}
        /\ G' = IF G[w.g].st = "none" THEN [G EXCEPT ![w.g] = Live(w.e)] ELSE G
        /\ UNCHANGED <<P, F, B, want, ctr, dels, pub, rel>>

\* Deleted: of a removed subject, of an ending assignment, of a past gen
\* (fenced), and (rule sweep) one that no entry stands for.
Ending == IF Cell THEN P.ph = "Revoking" ELSE P.fz
Delete(g) ==
    /\ G[g].st = "live"
    /\ g < cur \/ (Mine(g) /\ (~want \/ Ending)) \/ ("sweep" \in Rules /\ g = cur /\ ~Mine(g))
    /\ G' = [G EXCEPT ![g].st = "del"] /\ dels' = dels \cup {g}
    /\ UNCHANGED <<P, F, B, want, ctr, late, pub, rel>>
LateDelete(g) ==
    /\ g \in dels /\ G[g].st = "live"
    /\ G' = [G EXCEPT ![g].st = "del"]
    /\ UNCHANGED <<P, F, B, want, ctr, late, dels, pub, rel>>

\* The entry goes once its grant was released at the backend: the grant is
\* being deleted, and its provider's finalizer is gone.
\* fencedEntryGoes: also once the Complete Fence of this gen names it.
MayDrop ==
    /\ P.rec # 0
    /\ \/ G[cur].st = "del" /\ ~G[cur].prov /\ (Mine(cur) \/ Mut("dropByName"))
       \/ Mut("dropWhenAbsent") /\ G[cur].st = "none" /\ (~want \/ Ending)
       \/ "fencedEntryGoes" \in Rules /\ Ending /\ F[cur].st = "complete" /\ F[cur].n = P.rec
Drop ==
    /\ MayDrop /\ P' = [P EXCEPT !.rec = 0]
    /\ UNCHANGED <<G, F, B, want, ctr, late, dels, pub, rel>>
RemoveFinalizer(g) ==
    /\ G[g].st = "del" /\ ~G[g].prov /\ ~Mine(g)
    /\ G' = [G EXCEPT ![g] = NoGrant]
    /\ UNCHANGED <<P, F, B, want, ctr, late, dels, pub, rel>>

\* Writes of P are updates on the resourceVersion read, so a late one that
\* lost is no step. The mutations write anyway: a late removal of the entry,
\* and the broker's phase with the whole status it once read.
AdmitStatus ==
    /\ \/ Mut("dropUnconditional") /\ MayDrop /\ late' = late \cup {[k |-> "drop", g |-> cur, e |-> P.rec, p |-> P]}
       \/ Mut("brokerOverwrites") /\ Cell /\ late' = late \cup {[k |-> "phase", g |-> cur, e |-> 0, p |-> P]}
    /\ Cardinality(late) < 2 /\ late' # late
    /\ UNCHANGED <<P, G, F, B, want, ctr, dels, pub, rel>>
CommitStatus ==
    \E w \in late :
        /\ w.k # "create" /\ late' = late \ {w}
        /\ P' = IF w.k = "drop" THEN [P EXCEPT !.rec = 0] ELSE [w.p EXCEPT !.ph = "Revoking"]
        /\ UNCHANGED <<G, F, B, want, ctr, dels, pub, rel>>
BrokerPhase ==
    /\ Cell /\ P.ph = "Active" /\ P' = [P EXCEPT !.ph = "Revoking"]
    /\ UNCHANGED <<G, F, B, want, ctr, late, dels, pub, rel>>

\* Fencing begins; the Fence is a copy of the record; the next gen. Central
\* may also end an assignment by releases alone, once its record is empty.
Freeze ==
    /\ ~P.fz /\ cur < MaxG /\ P' = [P EXCEPT !.fz = TRUE]
    /\ UNCHANGED <<G, F, B, want, ctr, late, dels, pub, rel>>
CreateFence ==
    /\ P.fz /\ F[cur].st = "none" /\ F' = [F EXCEPT ![cur] = [st |-> "made", n |-> P.rec]]
    /\ UNCHANGED <<P, G, B, want, ctr, late, dels, pub, rel>>
FenceLand(g) ==
    /\ F[g].st = "made" /\ F' = [F EXCEPT ![g].st = "complete"]
    /\ B' = [B EXCEPT !.wm = Max(@, F[g].n), !.hold = {x \in @ : x > F[g].n}]
    /\ UNCHANGED <<P, G, want, ctr, late, dels, pub, rel>>
Advance ==
    /\ P.fz /\ P.ph = "Active" /\ cur < MaxG
    /\ \/ F[cur].st = "complete" /\ P.rec \in {0, F[cur].n}
       \/ ~Cell /\ P.rec = 0 /\ F[cur].st = "none"
    /\ P' = [P EXCEPT !.gen = @ + 1, !.fz = FALSE, !.rec = 0, !.taken = 0]
    /\ UNCHANGED <<G, F, B, want, ctr, late, dels, pub, rel>>

-----------------------------------------------------------------------------
(* The provider's library, and the backend.                                 *)

AddFinalizer(g) ==
    /\ Mut("finalizerLate") /\ G[g].st = "live" /\ ~G[g].prov /\ G' = [G EXCEPT ![g].prov = TRUE]
    /\ UNCHANGED <<P, F, B, want, ctr, late, dels, pub, rel>>
Send(g) ==
    /\ G[g].st = "live" /\ G[g].prov /\ G[g].e \notin pub /\ pub' = pub \cup {G[g].e}
    /\ UNCHANGED <<P, G, F, B, want, ctr, late, dels, rel>>
\* Delegate, or a cell's Publish, AuthorizeHost, Commit: at any time once sent.
PublishLand(e) ==
    /\ e \in pub /\ e > B.wm /\ e \notin B.tomb
    /\ ~Cell => B.hold \subseteq {e}
    /\ B' = [B EXCEPT !.hold = @ \cup {e}, !.known = @ \cup {e}]
    /\ UNCHANGED <<P, G, F, want, ctr, late, dels, pub, rel>>
\* A release. In the cell it tombstones the attachment, in central it records
\* the end of the range; in both also when the backend never saw it.
Released(e) ==
    IF Mut("noTombstone") /\ e \notin B.known THEN B
    ELSE IF Cell THEN [B EXCEPT !.hold = @ \ {e}, !.tomb = @ \cup {e}]
    ELSE [B EXCEPT !.hold = @ \ {e}, !.wm = Max(@, e)]
Release(g) ==  \* the answer lets the provider's finalizer go
    /\ G[g].st = "del" /\ G[g].prov
    /\ ~Cell => \A x \in B.hold : x >= G[g].e
    /\ B' = Released(G[g].e) /\ G' = [G EXCEPT ![g].prov = FALSE] /\ rel' = rel \cup {G[g].e}
    /\ UNCHANGED <<P, F, want, ctr, late, dels, pub>>
LateRelease(e) ==
    /\ e \in rel /\ (~Cell => \A x \in B.hold : x >= e) /\ B' = Released(e)
    /\ UNCHANGED <<P, G, F, want, ctr, late, dels, pub, rel>>

-----------------------------------------------------------------------------
Next ==
    \/ Want \/ Create \/ AdmitCreate \/ CommitCreate \/ Drop \/ AdmitStatus \/ CommitStatus
    \/ BrokerPhase \/ Freeze \/ CreateFence \/ Advance
    \/ \E e \in Epochs : Record(e) \/ PublishLand(e) \/ LateRelease(e)
    \/ \E g \in Gens : \/ Delete(g) \/ LateDelete(g) \/ RemoveFinalizer(g) \/ FenceLand(g)
                       \/ AddFinalizer(g) \/ Send(g) \/ Release(g)
Spec == Init /\ [][Next]_vars
FairSpec ==
    /\ Spec /\ WF_vars(CommitCreate) /\ WF_vars(Drop) /\ WF_vars(CreateFence) /\ WF_vars(Advance)
    /\ WF_vars(Create)
    /\ \A g \in Gens : /\ WF_vars(Delete(g)) /\ WF_vars(RemoveFinalizer(g))
                       /\ WF_vars(FenceLand(g)) /\ WF_vars(Release(g))

\* Access only for what the record names: whatever holds the subject is in the
\* record that the next Fence, Revoked and the next epoch go by.
HolderRecorded == B.hold \subseteq {P.rec}
OneHolder == Cardinality(B.hold) <= 1

\* A grant that no entry stands for goes away, and frees its name.
OrphanGoes == \A g \in Gens : (G[g].st # "none" /\ ~Mine(g)) ~> (G[g].st = "none" \/ Mine(g))
\* An ending assignment empties its record; a removed subject leaves it.
RecordEmpties == (Ending /\ P.rec # 0) ~> (P.rec = 0 \/ ~Ending)
RemovalCompletes == (~want /\ P.rec # 0) ~> (P.rec = 0 \/ want)
=============================================================================
