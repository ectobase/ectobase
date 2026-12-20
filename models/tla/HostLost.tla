------------------------------ MODULE HostLost ------------------------------
(***************************************************************************)
(* The Lost declaration of one host name, serialized on its host Lease     *)
(* ([af] §4.21 "The Lost decision" and "Lost serialized on the Lease";     *)
(* plan B B7.4b.17; spec #72).                                             *)
(*                                                                         *)
(* The Lost declaration writes the Host; a renewal writes the Lease: two   *)
(* keys. Admitting Lost on a quorum read of the Lease's resourceVersion    *)
(* alone is a write skew: a renewal can commit between that read and the   *)
(* Host write's commit (Mutation = "lostWithoutMarker"). The decided fix:  *)
(*  1. the hostwatch CASes a lost marker (Host UID, session) onto the      *)
(*     Lease at the resourceVersion it saw unrenewed;                      *)
(*  2. hvadmission refuses every update of a marked Lease, renewals and a  *)
(*     restarted session of the same incarnation included (the B7.4b.17    *)
(*     deviation); a new incarnation's takeover leaves it inert (here:     *)
(*     removes it);                                                        *)
(*  3. cellcontrollers admits Lost only when a quorum read shows the       *)
(*     current incarnation's Lease marked for that Host UID at the         *)
(*     declared resourceVersion;                                           *)
(*  4. a marker whose Lost write never landed is completed by the next     *)
(*     leader.                                                             *)
(*                                                                         *)
(* Time is abstracted: the hostwatch may propose Lost on any copy it sees. *)
(* The observation window (leaseDurationSeconds + hostGracePeriod) decides *)
(* when a proposal is right, not whether the serialization holds.          *)
(***************************************************************************)
EXTENDS Naturals

CONSTANTS
    MaxRv,       \* bound on the host's own Lease writes (renewals, takeovers)
    Crashes,     \* controller manager failovers
    Recreate,    \* TRUE: a cell admin may delete and recreate the Host once
    Mutation     \* "none", or one check dropped (README, mutations)

MutationSet == {"none", "lostWithoutMarker", "renewMarked", "restartRemarks"}
ASSUME Mutation \in MutationSet /\ MaxRv \in Nat /\ Crashes \in Nat

UIDs == {1, 2}
Sessions == {1, 2}
NoMarker == [u |-> 0, s |-> 0, at |-> 0]

VARIABLES
    uid,        \* the Host object's metadata.uid (its incarnation)
    lost,       \* Host status: Lost=True
    lostRv,     \* status.lostLeaseResourceVersion of the admitted Lost
    holder,     \* host Lease spec.holderIdentity: [u, s] (u = 0: no Lease yet)
    rv,         \* host Lease resourceVersion
    marker,     \* the lost marker on the Lease, NoMarker if none
    renewedAt,  \* per incarnation: the resourceVersion of its last committed renewal
    dead,       \* the current incarnation's computelet stopped renewing for good
    cm,         \* the controller manager: [st, b (the rv it acts on), u (Host UID)]
    crashes,    \* failovers left
    skew        \* history: a Lost committed past a renewal of the incarnation it names

vars == <<uid, lost, lostRv, holder, rv, marker, renewedAt, dead, cm, crashes, skew>>

Idle == [st |-> "idle", b |-> 0, u |-> 0]
Marked(u) == marker # NoMarker /\ marker.u = u

Init ==
    /\ uid = 1 /\ lost = FALSE /\ lostRv = 0
    /\ holder = [u |-> 1, s |-> 1] /\ rv = 1
    /\ marker = NoMarker
    /\ renewedAt = [u \in UIDs |-> IF u = 1 THEN 1 ELSE 0]
    /\ dead = FALSE /\ cm = Idle /\ crashes = Crashes /\ skew = FALSE

-----------------------------------------------------------------------------
(* The host's computelet.                                                   *)

\* A renewal by the holding session: refused on a marked Lease.
Renew ==
    /\ ~dead /\ holder.u = uid /\ rv < MaxRv
    /\ ~Marked(holder.u) \/ Mutation = "renewMarked"
    /\ rv' = rv + 1 /\ renewedAt' = [renewedAt EXCEPT ![uid] = rv + 1]
    /\ UNCHANGED <<uid, lost, lostRv, holder, marker, dead, cm, crashes, skew>>

\* A new session of the same incarnation takes the Lease over (a computelet
\* restart): refused while the Lease is marked for this incarnation.
Restart ==
    /\ ~dead /\ holder.u = uid /\ holder.s = 1 /\ rv < MaxRv
    /\ ~Marked(uid) \/ Mutation = "renewMarked"
    /\ holder' = [u |-> uid, s |-> 2]
    /\ rv' = rv + 1 /\ renewedAt' = [renewedAt EXCEPT ![uid] = rv + 1]
    /\ UNCHANGED <<uid, lost, lostRv, marker, dead, cm, crashes, skew>>

\* The computelet stops renewing for good (the host died or hangs).
Die ==
    /\ ~dead
    /\ dead' = TRUE
    /\ UNCHANGED <<uid, lost, lostRv, holder, rv, marker, renewedAt, cm, crashes, skew>>

\* A cell admin deletes and recreates the Host: a new object, never Lost.
RecreateHost ==
    /\ Recreate /\ uid = 1
    /\ uid' = 2 /\ lost' = FALSE /\ lostRv' = 0 /\ dead' = FALSE
    /\ UNCHANGED <<holder, rv, marker, renewedAt, cm, crashes, skew>>

\* The new incarnation's first session takes the Lease over; the marker of
\* the old incarnation goes with it.
TakeOver ==
    /\ ~dead /\ holder.u # uid /\ rv < MaxRv
    /\ holder' = [u |-> uid, s |-> 1] /\ marker' = NoMarker
    /\ rv' = rv + 1 /\ renewedAt' = [renewedAt EXCEPT ![uid] = rv + 1]
    /\ UNCHANGED <<uid, lost, lostRv, dead, cm, crashes, skew>>

-----------------------------------------------------------------------------
(* The controller manager's hostwatch and cellcontrollers' admission.       *)

\* The hostwatch reads the Lease past its cache and proposes Lost on it. A
\* Lease already marked for the current incarnation is a predecessor's
\* unfinished declaration: it is completed, not marked again.
Observe ==
    /\ cm.st = "idle" /\ ~lost /\ holder.u = uid
    /\ IF Marked(uid) /\ Mutation # "restartRemarks"
       THEN cm' = [st |-> "marked", b |-> rv, u |-> uid]
       ELSE cm' = [st |-> "seen", b |-> rv, u |-> uid]
    /\ UNCHANGED <<uid, lost, lostRv, holder, rv, marker, renewedAt, dead, crashes, skew>>

\* The marker write: an update at the resourceVersion seen unrenewed (a CAS),
\* and hvadmission refuses any update of an already marked Lease. On a
\* conflict the count restarts.
Mark ==
    /\ cm.st = "seen" /\ Mutation # "lostWithoutMarker"
    /\ IF rv = cm.b /\ marker = NoMarker /\ holder.u = cm.u
       THEN /\ marker' = [u |-> holder.u, s |-> holder.s, at |-> rv + 1]
            /\ rv' = rv + 1
            /\ cm' = [cm EXCEPT !.st = "marked", !.b = rv + 1]
       ELSE /\ cm' = Idle
            /\ UNCHANGED <<marker, rv>>
    /\ UNCHANGED <<uid, lost, lostRv, holder, renewedAt, dead, crashes, skew>>

\* Admission's quorum read of the Lease. Fixed: the current incarnation's
\* Lease marked for this Host UID at the declared resourceVersion. Without
\* the marker (the old rule): held by the current UID at the declared
\* resourceVersion.
AdmitRead ==
    /\ \/ cm.st = "marked"
       \/ cm.st = "seen" /\ Mutation = "lostWithoutMarker"
    /\ IF /\ uid = cm.u /\ holder.u = uid /\ rv = cm.b
          /\ (Mutation = "lostWithoutMarker" \/ Marked(uid))
       THEN cm' = [cm EXCEPT !.st = "admitted"]
       ELSE cm' = Idle
    /\ UNCHANGED <<uid, lost, lostRv, holder, rv, marker, renewedAt, dead, crashes, skew>>

\* The Host write commits, with its metadata.uid precondition.
Commit ==
    /\ cm.st = "admitted"
    /\ IF uid = cm.u
       THEN /\ lost' = TRUE /\ lostRv' = cm.b
            /\ skew' = (skew \/ renewedAt[uid] > cm.b)
       ELSE UNCHANGED <<lost, lostRv, skew>>
    /\ cm' = Idle
    /\ UNCHANGED <<uid, holder, rv, marker, renewedAt, dead, crashes>>

\* A failover: the next leader starts afresh.
Crash ==
    /\ crashes > 0 /\ cm.st # "idle"
    /\ crashes' = crashes - 1 /\ cm' = Idle
    /\ UNCHANGED <<uid, lost, lostRv, holder, rv, marker, renewedAt, dead, skew>>

-----------------------------------------------------------------------------
Next ==
    \/ Renew \/ Restart \/ Die \/ RecreateHost \/ TakeOver
    \/ Observe \/ Mark \/ AdmitRead \/ Commit \/ Crash

Fairness == WF_vars(Observe) /\ WF_vars(Mark) /\ WF_vars(AdmitRead) /\ WF_vars(Commit)

Spec == Init /\ [][Next]_vars
FairSpec == Spec /\ Fairness

-----------------------------------------------------------------------------
(* Properties.                                                              *)
TypeOK ==
    /\ uid \in UIDs /\ lost \in BOOLEAN /\ dead \in BOOLEAN /\ skew \in BOOLEAN
    /\ holder.u \in UIDs /\ holder.s \in Sessions
    /\ cm.st \in {"idle", "seen", "marked", "admitted"}

\* Lost never commits past a renewal of the incarnation it names: the write
\* skew between the Host and the Lease.
LostSerialized == ~skew

\* A marked Lease is never renewed: the marked session (and, per B7.4b.17,
\* every session of its incarnation) is never live again.
MarkedNeverRenewed == marker # NoMarker => renewedAt[marker.u] < marker.at

\* A Lost incarnation has not renewed since the Lease state Lost was decided on.
LostStaysLost == lost => renewedAt[uid] <= lostRv

\* A host that stops renewing while holding its incarnation's Lease is
\* declared Lost (or recreated), also across failovers between the marker
\* and the Lost write.
DeadHostDeclaredLost ==
    \A u \in UIDs : (dead /\ uid = u /\ holder.u = u) ~> (lost \/ uid # u)

=============================================================================
