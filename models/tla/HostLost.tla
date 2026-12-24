------------------------------ MODULE HostLost ------------------------------
(***************************************************************************)
(* The Lost declaration of one host name, serialized on its host Lease     *)
(* ([af] §4.21 "The Lost decision" and "Lost serialized on the Lease";     *)
(* plan B B7.4b.17; spec #72), the end of its generation, and its return   *)
(* (M5 contracts 13.17).                                                   *)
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
(* The return: a host whose renewal is refused echoes the marker on its    *)
(* Host. If its generation has ended, it lets go first and writes a new    *)
(* name with the echo. The hostwatch then clears Lost on the Host, and     *)
(* removes the marker after that. The end of the generation is a write on  *)
(* the Host too. Every write of the hostwatch on the Host is conditional   *)
(* on the version it decided on, and so is the marker's removal on the     *)
(* Lease: one that a deposed leader sent may land late.                    *)
(*                                                                         *)
(* Time is abstracted: the hostwatch may propose Lost on any copy it sees. *)
(* The observation window (leaseDurationSeconds + hostGracePeriod) decides *)
(* when a proposal is right, not whether the serialization holds. The      *)
(* order to end the generation may come at any time (End needs none).      *)
(***************************************************************************)
EXTENDS Naturals

CONSTANTS
    MaxRv,       \* bound on the host's own writes (renewals, takeovers, returns)
    Crashes,     \* controller manager failovers
    Recreate,    \* TRUE: a cell admin may delete and recreate the Host once
    Mutation     \* "none", or one check dropped (README, mutations)

MutationSet == {"none", "lostWithoutMarker", "renewMarked", "restartRemarks",
                "blindHostWrites", "leaseFirst", "completesReturned", "clearsEnded"}
ASSUME Mutation \in MutationSet /\ MaxRv \in Nat /\ Crashes \in Nat

UIDs == {1, 2}
Sessions == {1, 2}
NoMarker == [u |-> 0, s |-> 0, at |-> 0]

VARIABLES
    uid,        \* the Host object's metadata.uid (its incarnation)
    lost,       \* Host status: Lost=True
    lostRv,     \* status.lostLeaseResourceVersion of the admitted Lost
    over,       \* the Host says that its present generation has ended
    refused,    \* a provider refuses its present generation as ended
    echo,       \* the marker the host echoes on its Host (its at; 0: none)
    stale,      \* of "cm" and "fly": decided on a version of the Host that is gone
    holder,     \* host Lease spec.holderIdentity: [u, s] (u = 0: no Lease yet)
    rv,         \* host Lease resourceVersion
    marker,     \* the lost marker on the Lease, NoMarker if none
    renewedAt,  \* per incarnation: the resourceVersion of its last committed renewal
    dead,       \* the current incarnation's computelet stopped renewing for good
    cm,         \* the controller manager: [st, b (the rv it acts on), u (Host UID)]
    fly,        \* a deposed leader's write on its way
    crashes,    \* failovers left
    skew        \* history: a write of the hostwatch landed on what it must not

hostobj == <<uid, lost, lostRv, over, refused, echo>>
lease == <<holder, rv, marker, renewedAt>>
vars == <<hostobj, stale, lease, dead, cm, fly, crashes, skew>>

Idle == [st |-> "idle", b |-> 0, u |-> 0]
Marked(u) == marker # NoMarker /\ marker.u = u
Mut(x) == Mutation = x

Init ==
    /\ uid = 1 /\ lost = FALSE /\ lostRv = 0 /\ over = FALSE /\ refused = FALSE /\ echo = 0 /\ stale = {}
    /\ holder = [u |-> 1, s |-> 1] /\ rv = 1
    /\ marker = NoMarker
    /\ renewedAt = [u \in UIDs |-> IF u = 1 THEN 1 ELSE 0]
    /\ dead = FALSE /\ cm = Idle /\ fly = Idle /\ crashes = Crashes /\ skew = FALSE

-----------------------------------------------------------------------------
(* The host's computelet.                                                   *)

\* A renewal by the holding session: refused on a marked Lease.
Renew ==
    /\ ~dead /\ holder.u = uid /\ rv < MaxRv
    /\ ~Marked(holder.u) \/ Mut("renewMarked")
    /\ rv' = rv + 1 /\ renewedAt' = [renewedAt EXCEPT ![uid] = rv + 1]
    /\ UNCHANGED <<hostobj, stale, holder, marker, dead, cm, fly, crashes, skew>>

\* A new session of the same incarnation takes the Lease over (a computelet
\* restart): refused while the Lease is marked for this incarnation.
Restart ==
    /\ ~dead /\ holder.u = uid /\ holder.s = 1 /\ rv < MaxRv
    /\ ~Marked(uid) \/ Mut("renewMarked")
    /\ holder' = [u |-> uid, s |-> 2]
    /\ rv' = rv + 1 /\ renewedAt' = [renewedAt EXCEPT ![uid] = rv + 1]
    /\ UNCHANGED <<hostobj, stale, marker, dead, cm, fly, crashes, skew>>

\* Its renewal is refused: it echoes the marker. If its generation has ended,
\* lost or not, it let go of everything first, and takes a new name in the same
\* write.
Return ==
    /\ ~dead /\ rv < MaxRv /\ (over \/ (Marked(uid) /\ echo # marker.at))
    /\ echo' = IF Marked(uid) THEN marker.at ELSE echo
    /\ over' = FALSE /\ refused' = (refused /\ ~over) /\ stale' = {"cm", "fly"}
    /\ UNCHANGED <<uid, lost, lostRv, lease, dead, cm, fly, crashes, skew>>

\* The computelet stops renewing for good (the host died or hangs).
Die ==
    /\ ~dead
    /\ dead' = TRUE
    /\ UNCHANGED <<hostobj, stale, lease, cm, fly, crashes, skew>>

\* A cell admin deletes and recreates the Host: a new object, never Lost.
RecreateHost ==
    /\ Recreate /\ uid = 1
    /\ uid' = 2 /\ lost' = FALSE /\ lostRv' = 0 /\ over' = FALSE /\ refused' = FALSE /\ echo' = 0 /\ stale' = {"cm", "fly"}
    /\ dead' = FALSE
    /\ UNCHANGED <<lease, cm, fly, crashes, skew>>

\* The new incarnation's first session takes the Lease over; the marker of
\* the old incarnation goes with it.
TakeOver ==
    /\ ~dead /\ holder.u # uid /\ rv < MaxRv
    /\ holder' = [u |-> uid, s |-> 1] /\ marker' = NoMarker
    /\ rv' = rv + 1 /\ renewedAt' = [renewedAt EXCEPT ![uid] = rv + 1]
    /\ UNCHANGED <<hostobj, stale, dead, cm, fly, crashes, skew>>

-----------------------------------------------------------------------------
(* The controller manager's hostwatch and cellcontrollers' admission.       *)

\* The host asked to come back from this very loss.
Returned == Marked(uid) /\ echo = marker.at

\* The hostwatch reads the Lease past its cache and proposes Lost on it. A
\* Lease already marked for the current incarnation is a predecessor's
\* unfinished declaration: it is completed, not marked again. Not so if the
\* host returned: then the marker goes.
Observe ==
    /\ cm.st = "idle" /\ ~lost /\ holder.u = uid
    /\ ~Returned \/ Mut("completesReturned")
    /\ IF Marked(uid) /\ ~Mut("restartRemarks")
       THEN cm' = [st |-> "marked", b |-> rv, u |-> uid]
       ELSE cm' = [st |-> "seen", b |-> rv, u |-> uid]
    /\ stale' = stale \ {"cm"} /\ UNCHANGED <<hostobj, lease, dead, fly, crashes, skew>>

\* The marker write: an update at the resourceVersion seen unrenewed (a CAS),
\* and hvadmission refuses any update of an already marked Lease. On a
\* conflict the count restarts.
Mark ==
    /\ cm.st = "seen" /\ ~Mut("lostWithoutMarker")
    /\ IF rv = cm.b /\ marker = NoMarker /\ holder.u = cm.u
       THEN /\ marker' = [u |-> holder.u, s |-> holder.s, at |-> rv + 1]
            /\ rv' = rv + 1
            /\ cm' = [cm EXCEPT !.st = "marked", !.b = rv + 1]
       ELSE /\ cm' = Idle
            /\ UNCHANGED <<marker, rv>>
    /\ UNCHANGED <<hostobj, stale, holder, renewedAt, dead, fly, crashes, skew>>

\* Admission's quorum read of the Lease. Fixed: the current incarnation's
\* Lease marked for this Host UID at the declared resourceVersion. Without
\* the marker (the old rule): held by the current UID at the declared
\* resourceVersion.
AdmitRead ==
    /\ \/ cm.st = "marked"
       \/ cm.st = "seen" /\ Mut("lostWithoutMarker")
    /\ IF /\ uid = cm.u /\ holder.u = uid /\ rv = cm.b
          /\ (Mut("lostWithoutMarker") \/ Marked(uid))
       THEN cm' = [cm EXCEPT !.st = "admitted"]
       ELSE cm' = Idle
    /\ UNCHANGED <<hostobj, stale, lease, dead, fly, crashes, skew>>

\* A provider ended the generation without a word of this cell: central fenced the
\* whole cell, or the cell was restored.
Refuse ==
    /\ ~refused /\ refused' = TRUE
    /\ UNCHANGED <<uid, lost, lostRv, over, echo, stale, lease, dead, cm, fly, crashes, skew>>

\* Somebody ordered the end of a lost host's generation, or a provider refuses it.
DecideEnd ==
    /\ cm.st = "idle" /\ (lost \/ refused) /\ ~over
    /\ cm' = [st |-> "ending", b |-> 0, u |-> uid]
    /\ stale' = stale \ {"cm"} /\ UNCHANGED <<hostobj, lease, dead, fly, crashes, skew>>
\* The host returned from this loss, under a generation that has not ended.
DecideClear ==
    /\ cm.st = "idle" /\ lost /\ Returned
    /\ ~over \/ Mut("clearsEnded")
    /\ cm' = [st |-> "clearing", b |-> 0, u |-> uid]
    /\ stale' = stale \ {"cm"} /\ UNCHANGED <<hostobj, lease, dead, fly, crashes, skew>>
\* Lost is off the Host, or never got there: the marker goes.
DecideDrop ==
    /\ cm.st = "idle" /\ Returned /\ (~lost \/ Mut("leaseFirst"))
    /\ cm' = [st |-> "dropping", b |-> rv, u |-> uid]
    /\ stale' = stale \ {"cm"} /\ UNCHANGED <<hostobj, lease, dead, fly, crashes, skew>>

\* The write w of a hostwatch reaches the apiserver. On the Host: at the UID and
\* the version it decided on. On the Lease: at its version.
Land(w, old) ==
    LET ok == uid = w.u /\ (~old \/ Mut("blindHostWrites")) IN
    /\ IF w.st = "dropping"
       THEN /\ UNCHANGED <<hostobj, stale, skew>>
            /\ IF rv = w.b THEN marker' = NoMarker /\ rv' = rv + 1 ELSE UNCHANGED <<marker, rv>>
       ELSE /\ UNCHANGED <<marker, rv>>
            /\ IF ~ok THEN UNCHANGED <<hostobj, stale, skew>>
               ELSE /\ UNCHANGED <<uid, refused, echo>> /\ stale' = {"cm", "fly"}
                    /\ lost' = (IF w.st = "admitted" THEN TRUE ELSE IF w.st = "clearing" THEN FALSE ELSE lost)
                    /\ lostRv' = IF w.st = "admitted" THEN w.b ELSE lostRv
                    /\ over' = (over \/ w.st = "ending")
                    /\ skew' = (skew \/ (w.st = "admitted" /\ renewedAt[uid] > w.b))
    /\ UNCHANGED <<holder, renewedAt, dead, crashes>>

Writes == {"admitted", "ending", "clearing", "dropping"}
Commit == cm.st \in Writes /\ Land(cm, "cm" \in stale) /\ cm' = Idle /\ UNCHANGED fly
LandLate == fly.st \in Writes /\ Land(fly, "fly" \in stale) /\ fly' = Idle /\ UNCHANGED cm

\* A failover: the next leader starts afresh. A write of the old one may still
\* be on its way.
Crash ==
    /\ crashes > 0 /\ cm.st # "idle"
    /\ crashes' = crashes - 1 /\ cm' = Idle
    /\ \/ UNCHANGED <<fly, stale>>
       \/ /\ cm.st \in Writes /\ fly' = cm
          /\ stale' = IF "cm" \in stale THEN {"cm", "fly"} ELSE stale \ {"fly"}
    /\ UNCHANGED <<hostobj, lease, dead, skew>>

-----------------------------------------------------------------------------
Next ==
    \/ Renew \/ Restart \/ Return \/ Die \/ RecreateHost \/ TakeOver
    \/ Observe \/ Mark \/ AdmitRead \/ Commit \/ Crash \/ LandLate
    \/ Refuse \/ DecideEnd \/ DecideClear \/ DecideDrop

\* Orders to end a generation and to clear a loss compete: neither starves.
Fairness ==
    /\ WF_vars(Observe) /\ WF_vars(Mark) /\ WF_vars(AdmitRead) /\ WF_vars(Commit)
    /\ WF_vars(Return) /\ SF_vars(DecideClear) /\ SF_vars(DecideDrop)

Spec == Init /\ [][Next]_vars
FairSpec == Spec /\ Fairness

-----------------------------------------------------------------------------
(* Properties.                                                              *)
TypeOK ==
    /\ uid \in UIDs /\ lost \in BOOLEAN /\ dead \in BOOLEAN /\ skew \in BOOLEAN /\ over \in BOOLEAN
    /\ holder.u \in UIDs /\ holder.s \in Sessions
    /\ cm.st \in {"idle", "seen", "marked"} \cup Writes /\ fly.st \in {"idle"} \cup Writes

\* Lost never commits past a renewal of the incarnation it names: the write
\* skew between the Host and the Lease.
LostSerialized == ~skew

\* A marked Lease is never renewed: the marked session (and, per B7.4b.17,
\* every session of its incarnation) is never live again.
MarkedNeverRenewed == marker # NoMarker => renewedAt[marker.u] < marker.at

\* A Lost incarnation has not renewed since the Lease state Lost was decided on.
LostStaysLost == lost => renewedAt[uid] <= lostRv

\* A generation ends only while its host is lost or a provider refuses it, and Lost
\* goes only once the host has another one.
EndedHasReason == over => lost \/ refused

\* A host that stops renewing while holding its incarnation's Lease is
\* declared Lost (or recreated), also across failovers between the marker
\* and the Lost write.
DeadHostDeclaredLost ==
    \A u \in UIDs : (dead /\ uid = u /\ holder.u = u) ~> (lost \/ uid # u)

\* A host that asked to come back can renew again, whatever failed between the
\* two writes; or its generation ended, or it is another incarnation.
ReturnedComesBack ==
    \A u \in UIDs : (uid = u /\ Returned) ~> (~Marked(u) \/ over \/ uid # u)

=============================================================================
