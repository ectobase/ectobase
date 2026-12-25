------------------------------ MODULE HostLost ------------------------------
(***************************************************************************)
(* The Lost declaration of one host name, serialized on its host Lease     *)
(* ([af] §4.21 "The Lost decision" and "Lost serialized on the Lease";     *)
(* plan B B7.4b.17; spec #72), its return (M5 contracts 13.17), and with   *)
(* Run what becomes of a run of a VM on it: no Fence names a host, and a   *)
(* host that is back lets go only of what was cut off (proposal of         *)
(* 2026-12-24, "a Fence cuts off attachments, not hosts").                 *)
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
(* Host. The hostwatch then clears Lost on the Host, and removes the       *)
(* marker after that. Every write of the hostwatch on the Host is          *)
(* conditional on the version it decided on, and so is the marker's        *)
(* removal on the Lease: one that a deposed leader sent may land late.     *)
(*                                                                         *)
(* The run: epoch 1 of a Machine, on the first incarnation of the Host.    *)
(* Its end is one write, the closed record, which says why: "asks" (a      *)
(* move, a deletion: the host is to let go of it) or "lost". Whoever       *)
(* closes it may learn late that the host is back. Then the host lets go   *)
(* of the run itself, and no Fence is needed. While the host is lost, the  *)
(* Fence follows, and cuts off this run and nothing else. It may stay open *)
(* for good (OpenFence): a provider that is gone, or an operator who never *)
(* confirms. So the host is told by the closed record, not by the Fence.   *)
(* The Machine may be held: its next epoch waits.                          *)
(*                                                                         *)
(* Time is abstracted: the hostwatch may propose Lost on any copy it sees. *)
(* The observation window (leaseDurationSeconds + hostGracePeriod) decides *)
(* when a proposal is right, not whether the serialization holds.          *)
(***************************************************************************)
EXTENDS Naturals

CONSTANTS
    MaxRv,       \* bound on the host's own writes (renewals, takeovers, returns)
    Crashes,     \* controller manager failovers
    Recreate,    \* TRUE: a cell admin may delete and recreate the Host once
    Run,         \* TRUE: a run of a VM is on the host
    OpenFence,   \* TRUE: its Fence may stay open for good
    Mutation     \* "none", or one check dropped (README, mutations)

MutationSet == {"none", "lostWithoutMarker", "renewMarked", "restartRemarks",
                "blindHostWrites", "leaseFirst", "completesReturned",
                "onlyTheFence", "tellsAfterFence", "heldKeeps", "returnIsRelease", "returnDropsAll", "workFirst"}
ASSUME Mutation \in MutationSet /\ MaxRv \in Nat /\ Crashes \in Nat

UIDs == {1, 2}
Sessions == {1, 2}
NoMarker == [u |-> 0, s |-> 0, at |-> 0]

VARIABLES
    uid,        \* the Host object's metadata.uid (its incarnation)
    lost,       \* Host status: Lost=True
    lostRv,     \* status.lostLeaseResourceVersion of the admitted Lost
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
    skew,       \* history: a write of the hostwatch landed on what it must not
    rec,        \* the record of the run: "open", or closed: "asks" | "lost"
    cut,        \* its Fence: "no" | "made" | "done" (enforced: the run writes no more)
    told,       \* the cell knows that the host is to let go of the run's copy
    copy,       \* the host has the copy, whose guest may run
    held,       \* the Machine is held
    next,       \* its next epoch may run, on another host
    work        \* new work came to the host while it had the copy of a closed run: "no" |
                \* "untold" (its cell did not know yet) | "told"

hostobj == <<uid, lost, lostRv, echo>>
run == <<rec, cut, told, copy, held, next, work>>
lease == <<holder, rv, marker, renewedAt>>
vars == <<hostobj, stale, lease, dead, cm, fly, crashes, skew, run>>

Idle == [st |-> "idle", b |-> 0, u |-> 0]
Marked(u) == marker # NoMarker /\ marker.u = u
Mut(x) == Mutation = x

Init ==
    /\ uid = 1 /\ lost = FALSE /\ lostRv = 0 /\ echo = 0 /\ stale = {}
    /\ holder = [u |-> 1, s |-> 1] /\ rv = 1
    /\ marker = NoMarker
    /\ renewedAt = [u \in UIDs |-> IF u = 1 THEN 1 ELSE 0]
    /\ dead = FALSE /\ cm = Idle /\ fly = Idle /\ crashes = Crashes /\ skew = FALSE
    /\ rec = "open" /\ cut = "no" /\ told = FALSE /\ copy = Run /\ held \in {FALSE, Run} /\ next = FALSE /\ work = "no"

-----------------------------------------------------------------------------
(* The host's computelet.                                                   *)

\* A renewal by the holding session: refused on a marked Lease.
Renew ==
    /\ ~dead /\ holder.u = uid /\ rv < MaxRv
    /\ ~Marked(holder.u) \/ Mut("renewMarked")
    /\ rv' = rv + 1 /\ renewedAt' = [renewedAt EXCEPT ![uid] = rv + 1]
    /\ UNCHANGED <<hostobj, stale, holder, marker, dead, cm, fly, crashes, skew, run>>

\* A new session of the same incarnation takes the Lease over (a computelet
\* restart): refused while the Lease is marked for this incarnation.
Restart ==
    /\ ~dead /\ holder.u = uid /\ holder.s = 1 /\ rv < MaxRv
    /\ ~Marked(uid) \/ Mut("renewMarked")
    /\ holder' = [u |-> uid, s |-> 2]
    /\ rv' = rv + 1 /\ renewedAt' = [renewedAt EXCEPT ![uid] = rv + 1]
    /\ UNCHANGED <<hostobj, stale, marker, dead, cm, fly, crashes, skew, run>>

\* Its renewal is refused: it echoes the marker. It keeps its name, and
\* the guests that nobody cut off.
Return ==
    /\ ~dead /\ rv < MaxRv /\ Marked(uid) /\ echo # marker.at
    /\ echo' = marker.at /\ stale' = {"cm", "fly"}
    /\ copy' = (copy /\ ~Mut("returnDropsAll"))
    /\ UNCHANGED <<uid, lost, lostRv, lease, dead, cm, fly, crashes, skew, rec, cut, told, held, next, work>>

\* The computelet stops renewing for good (the host died or hangs).
Die ==
    /\ ~dead
    /\ dead' = TRUE
    /\ UNCHANGED <<hostobj, stale, lease, cm, fly, crashes, skew, run>>

\* A cell admin deletes and recreates the Host: a new object, never Lost.
RecreateHost ==
    /\ Recreate /\ uid = 1
    /\ uid' = 2 /\ lost' = FALSE /\ lostRv' = 0 /\ echo' = 0 /\ stale' = {"cm", "fly"}
    /\ dead' = FALSE
    /\ UNCHANGED <<lease, cm, fly, crashes, skew, run>>

\* The new incarnation's first session takes the Lease over; the marker of
\* the old incarnation goes with it.
TakeOver ==
    /\ ~dead /\ holder.u # uid /\ rv < MaxRv
    /\ holder' = [u |-> uid, s |-> 1] /\ marker' = NoMarker
    /\ rv' = rv + 1 /\ renewedAt' = [renewedAt EXCEPT ![uid] = rv + 1]
    /\ UNCHANGED <<hostobj, stale, dead, cm, fly, crashes, skew, run>>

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
    /\ stale' = stale \ {"cm"} /\ UNCHANGED <<hostobj, lease, dead, fly, crashes, skew, run>>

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
    /\ UNCHANGED <<hostobj, stale, holder, renewedAt, dead, fly, crashes, skew, run>>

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
    /\ UNCHANGED <<hostobj, stale, lease, dead, fly, crashes, skew, run>>

\* The host returned from this loss.
DecideClear ==
    /\ cm.st = "idle" /\ lost /\ Returned
    /\ cm' = [st |-> "clearing", b |-> 0, u |-> uid]
    /\ stale' = stale \ {"cm"} /\ UNCHANGED <<hostobj, lease, dead, fly, crashes, skew, run>>
\* Lost is off the Host, or never got there: the marker goes.
DecideDrop ==
    /\ cm.st = "idle" /\ Returned /\ (~lost \/ Mut("leaseFirst"))
    /\ cm' = [st |-> "dropping", b |-> rv, u |-> uid]
    /\ stale' = stale \ {"cm"} /\ UNCHANGED <<hostobj, lease, dead, fly, crashes, skew, run>>

\* The write w of a hostwatch reaches the apiserver. On the Host: at the UID and
\* the version it decided on. On the Lease: at its version.
Land(w, old) ==
    LET ok == uid = w.u /\ (~old \/ Mut("blindHostWrites")) IN
    /\ IF w.st = "dropping"
       THEN /\ UNCHANGED <<hostobj, stale, skew>>
            /\ IF rv = w.b THEN marker' = NoMarker /\ rv' = rv + 1 ELSE UNCHANGED <<marker, rv>>
       ELSE /\ UNCHANGED <<marker, rv>>
            /\ IF ~ok THEN UNCHANGED <<hostobj, stale, skew>>
               ELSE /\ UNCHANGED <<uid, echo>> /\ stale' = {"cm", "fly"}
                    /\ lost' = (IF w.st = "admitted" THEN TRUE ELSE IF w.st = "clearing" THEN FALSE ELSE lost)
                    /\ lostRv' = IF w.st = "admitted" THEN w.b ELSE lostRv
                    /\ skew' = (skew \/ (w.st = "admitted" /\ renewedAt[uid] > w.b))
    /\ UNCHANGED <<holder, renewedAt, dead, crashes>>

Writes == {"admitted", "clearing", "dropping"}
Commit == cm.st \in Writes /\ Land(cm, "cm" \in stale) /\ cm' = Idle /\ UNCHANGED <<fly, run>>
LandLate == fly.st \in Writes /\ Land(fly, "fly" \in stale) /\ fly' = Idle /\ UNCHANGED <<cm, run>>

\* A failover: the next leader starts afresh. A write of the old one may still
\* be on its way.
Crash ==
    /\ crashes > 0 /\ cm.st # "idle"
    /\ crashes' = crashes - 1 /\ cm' = Idle
    /\ \/ UNCHANGED <<fly, stale>>
       \/ /\ cm.st \in Writes /\ fly' = cm
          /\ stale' = IF "cm" \in stale THEN {"cm", "fly"} ELSE stale \ {"fly"}
    /\ UNCHANGED <<hostobj, lease, dead, skew, run>>

-----------------------------------------------------------------------------
(* The run of a VM on the host.                                             *)
World == <<hostobj, stale, lease, dead, cm, fly, crashes, skew>>

\* The incarnation that the run is bound to was lost once, as whoever closes the
\* record sees it: the word may be old, the host back since.
SeenLost == lostRv # 0 \/ uid # 1
\* The one write that ends the epoch. A release that waits for its host turns into
\* a loss, never the other way.
Close(why) ==
    /\ Run /\ (why = "lost" => SeenLost)
    /\ rec = "open" \/ (rec = "asks" /\ why = "lost")
    /\ rec' = why
    /\ UNCHANGED <<World, cut, told, copy, held, next, work>>
\* Whoever makes it may have old news, and does not have to once the host is back.
MakeFence ==
    /\ rec = "lost" /\ cut = "no" /\ ~next
    /\ cut' = "made" /\ UNCHANGED <<World, rec, told, copy, held, next, work>>
Enforce ==
    /\ cut = "made" /\ cut' = "done"
    /\ UNCHANGED <<World, rec, told, copy, held, next, work>>
\* The release: the copy is deleted in the cell. The closed record is enough, as nothing leads
\* back to that epoch. The cell may be cut off from central, so this comes any time after.
Tell ==
    /\ ~told /\ rec # "open" /\ (Mut("tellsAfterFence") => rec = "asks" \/ cut = "done") /\ ~(held /\ Mut("heldKeeps"))
    /\ told' = TRUE /\ UNCHANGED <<World, rec, cut, copy, held, next, work>>
\* The host lets go of a deleted copy, and of what is bound to an earlier incarnation.
LetGo ==
    /\ copy /\ ~dead /\ (told \/ uid # 1)
    /\ copy' = FALSE /\ UNCHANGED <<World, rec, cut, told, held, next, work>>
Unhold == held /\ held' = FALSE /\ UNCHANGED <<World, rec, cut, told, copy, next, work>>
NextEpoch ==
    /\ ~next /\ ~held
    /\ \/ cut = "done" \/ (rec # "open" /\ ~copy /\ (Mut("onlyTheFence") => rec = "asks"))
       \/ rec # "open" /\ ~lost /\ Mut("returnIsRelease")
    /\ next' = TRUE /\ UNCHANGED <<World, rec, cut, told, copy, held, work>>
\* The cell places another VM on the host: not while it is to let go of a copy.
Place ==
    /\ Run /\ uid = 1 /\ ~lost /\ ~Marked(uid) /\ ~dead
    /\ ~(told /\ copy) \/ Mut("workFirst")
    /\ work = "no" /\ copy /\ rec # "open"     \* any other placement changes nothing
    /\ work' = IF told THEN "told" ELSE "untold"
    /\ UNCHANGED <<World, rec, cut, told, copy, held, next>>

RunSteps == Close("asks") \/ Close("lost") \/ MakeFence \/ Enforce \/ Tell \/ LetGo \/ Unhold \/ NextEpoch \/ Place

-----------------------------------------------------------------------------
Next ==
    \/ RunSteps
    \/ Renew \/ Restart \/ Return \/ Die \/ RecreateHost \/ TakeOver
    \/ Observe \/ Mark \/ AdmitRead \/ Commit \/ Crash \/ LandLate
    \/ DecideClear \/ DecideDrop

\* An operator need not end a hold, and nobody need close the record of a run that
\* goes on. A closed one whose host is lost is judged so in the end. A host that
\* works need not be suspected ever again: nothing may wait for its next loss.
Fairness ==
    /\ WF_vars(dead /\ Observe) /\ WF_vars(Mark) /\ WF_vars(AdmitRead) /\ WF_vars(Commit)
    /\ WF_vars(Return) /\ SF_vars(DecideClear) /\ SF_vars(DecideDrop)
    /\ WF_vars(rec = "asks" /\ copy /\ Close("lost")) /\ WF_vars((lost \/ uid # 1) /\ MakeFence) /\ (OpenFence \/ WF_vars(Enforce))
    /\ WF_vars(Tell) /\ WF_vars(LetGo) /\ WF_vars(NextEpoch)

Spec == Init /\ [][Next]_vars
FairSpec == Spec /\ Fairness

-----------------------------------------------------------------------------
(* Properties.                                                              *)
TypeOK ==
    /\ uid \in UIDs /\ lost \in BOOLEAN /\ dead \in BOOLEAN /\ skew \in BOOLEAN
    /\ holder.u \in UIDs /\ holder.s \in Sessions
    /\ cm.st \in {"idle", "seen", "marked"} \cup Writes /\ fly.st \in {"idle"} \cup Writes
    /\ rec \in {"open", "asks", "lost"} /\ cut \in {"no", "made", "done"} /\ work \in {"no", "untold", "told"}
    /\ {told, copy, held, next} \subseteq BOOLEAN

\* Lost never commits past a renewal of the incarnation it names: the write
\* skew between the Host and the Lease.
LostSerialized == ~skew

\* A marked Lease is never renewed: the marked session (and, per B7.4b.17,
\* every session of its incarnation) is never live again.
MarkedNeverRenewed == marker # NoMarker => renewedAt[marker.u] < marker.at

\* A Lost incarnation has not renewed since the Lease state Lost was decided on.
LostStaysLost == lost => renewedAt[uid] <= lostRv

\* The next epoch runs only once the host let go of the run, or the run is cut off.
OneRun == next => cut = "done" \/ ~copy
\* A Fence is for a run whose host was lost.
FenceIsForLoss == cut # "no" => rec = "lost" /\ SeenLost
\* A host that is back keeps a run that nobody ended.
KeepsTheRest == Run /\ ~copy => told \/ uid # 1
\* A host gets no new work before it let go of the copies that its cell knows to be
\* over. WorkNeverMeets, without the cell's knowledge, does not hold.
WorkWaits == work # "told"
WorkNeverMeets == work = "no"

\* A host that stops renewing while holding its incarnation's Lease is
\* declared Lost (or recreated), also across failovers between the marker
\* and the Lost write.
DeadHostDeclaredLost ==
    \A u \in UIDs : (dead /\ uid = u /\ holder.u = u) ~> (lost \/ uid # u)

\* A host that asked to come back can renew again, whatever failed between the
\* two writes; or it is another incarnation.
ReturnedComesBack ==
    \A u \in UIDs : (uid = u /\ Returned) ~> (~Marked(u) \/ uid # u)

\* A closed run is over in the end, also if its host came back in between.
ClosedEnds == (Run /\ rec # "open") ~> (cut = "done" \/ ~copy)
\* Then the Machine goes on, unless it is held.
GoesOn == (Run /\ rec # "open" /\ ~held) ~> next
\* No host keeps the guest of a closed run, held or not, whatever becomes of the Fence.
ClosedGoes == (Run /\ rec # "open") ~> (~copy \/ dead)

=============================================================================
