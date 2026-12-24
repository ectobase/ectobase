-------------------------- MODULE JournalResolution --------------------------
(***************************************************************************)
(* The resolution of an uncertain journal entry and the continuous         *)
(* re-quarantine ([af] §4.17, §4.19; the user's decision of 2026-12-20,    *)
(* B7.5 gate). One host, one attachment of one allocation:                 *)
(*                                                                         *)
(*   - the computelet's attach of it can time out; its original copy then  *)
(*     stays in flight and may reach the provider at any later time (the   *)
(*     delayed original), and the journal holds the call Uncertain;        *)
(*   - an exact repeat (the retry) resolves the entry only where the       *)
(*     provider promises safe retry (Guarantee: a released identity is     *)
(*     tombstoned, so a delayed copy never recreates it); its answer can   *)
(*     be lost to a crash before the resolution is recorded;               *)
(*   - central may release the allocation at any time; the computelet then *)
(*     detaches, which resolves the entry under the same promise only;     *)
(*   - the computelet's inventory snapshots the journal and the host (a    *)
(*     foreign machine may appear or go at any time) and echoes the        *)
(*     record's nonce; a snapshot may be published late (stale);           *)
(*   - the scheduler adds ForeignMachines (FM) and UnresolvedOperations    *)
(*     (UO) from the published inventory, under a new nonce when a reason  *)
(*     enters, and drops each reason only on a snapshot echoing the        *)
(*     current nonce that satisfies it;                                    *)
(*   - the gate admits a repeat while quarantined only under UO alone,     *)
(*     the allocation valid, no foreign machine reported, and the          *)
(*     provider's promise (the reconciliation exception).                  *)
(*   - the host may reboot once, in the middle of anything. The device and  *)
(*     every call on its way go with the old boot, as calls go over a      *)
(*     local socket. A plugin may have kept a call on its disk and take it *)
(*     up again. Nothing repeats it under the new generation (M5 plan      *)
(*     10.22). A release answered in the new boot resolves the entry, with *)
(*     or without the promise: after it the plugin sets the attachment up  *)
(*     no more. The reboot alone resolves nothing.                         *)
(*                                                                         *)
(* Mutation drops one check:                                               *)
(*   resolveWithoutGuarantee  a repeat resolves without the promise        *)
(*   releaseWithoutGuarantee  a detach resolves without the promise        *)
(*   exceptionIgnoresAllocation  the exception skips the allocation check  *)
(*   exceptionIgnoresForeign  the exception skips the foreign evidence     *)
(*   dropIgnoresNonce         a reason drops on a stale snapshot           *)
(*   dropAll                  a satisfied reason drops every reason        *)
(*   noTombstone              the provider promises, and keeps no tombstone *)
(*   rebootResolves           the reboot alone resolves and closes the entry *)
(*   resumesAfterRelease      a plugin takes a kept call up after its release *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANTS
    Guarantee,   \* the provider lists the attach in eri.ectobase.dev/safe-retry
    MaxNonce,    \* bound on the nonces the scheduler mints
    MaxForeign,  \* bound on foreign machines appearing
    MaxTime,     \* bound on the logical clock of snapshots
    Reboots,     \* TRUE: the host may reboot once
    Mutation

Reasons == {"FM", "UO"}
None == [nonce |-> 0, unres |-> FALSE, foreign |-> FALSE, at |-> 0, valid |-> FALSE]

VARIABLES
    alloc,      \* "valid" | "released": central's allocation of the attachment
    device,     \* "absent" | "present": the attachment at the provider
    tomb,       \* the provider tombstoned the attachment's identity
    orig,       \* the original attach: "none" | "sent" | "late" | "done" | "kept" (on the plugin's disk, over a reboot)
    booted,     \* the host rebooted
    freed,      \* the plugin answered the release in the new boot
    unres,      \* the journal holds the attach Uncertain, unresolved
    open,       \* the journal counts the attachment open
    foreign,    \* a foreign machine runs on the host
    appeared,   \* how many foreign machines appeared
    q,          \* the record's quarantine reasons
    nonce,      \* the record's quarantine nonce
    snap,       \* the inventory snapshot taken, not yet published
    inv,        \* the published inventory
    t,          \* the logical clock: a snapshot's time
    entered,    \* per reason, the time it last entered q
    dropEvidence, \* per reason, the snapshot time its last drop rested on
    dropSound,  \* per reason, whether that snapshot showed it satisfied
    badActivation, \* a repeat set the attachment up without a valid allocation
    badRetry    \* a repeat ran under quarantine with a foreign machine reported

vars == <<alloc, device, tomb, orig, booted, freed, unres, open, foreign, appeared, q, nonce, snap, inv, t,
          entered, dropEvidence, dropSound, badActivation, badRetry>>

Init ==
    /\ alloc = "valid"
    /\ device = "absent"
    /\ tomb = FALSE
    /\ orig = "none"
    /\ booted = FALSE
    /\ freed = FALSE
    /\ unres = FALSE
    /\ open = FALSE
    /\ foreign = FALSE
    /\ appeared = 0
    /\ q = {}
    /\ nonce = 0
    /\ snap = None
    /\ inv = None
    /\ t = 0
    /\ entered = [r \in Reasons |-> 0]
    /\ dropEvidence = [r \in Reasons |-> 0]
    /\ dropSound = [r \in Reasons |-> TRUE]
    /\ badActivation = FALSE
    /\ badRetry = FALSE

\* The provider processes an attach copy: a tombstoned identity is never set
\* up again where it promises safe retry.
Apply == IF Guarantee /\ tomb /\ Mutation # "noTombstone" THEN UNCHANGED device ELSE device' = "present"

\* The computelet sends the original attach: the gate admits it with a
\* valid allocation and no quarantine.
SendOriginal ==
    /\ orig = "none" /\ alloc = "valid" /\ q = {} /\ ~booted
    /\ orig' = "sent" /\ open' = TRUE
    /\ UNCHANGED <<alloc, device, tomb, unres, foreign, appeared, q, nonce, snap, inv, t, entered, dropEvidence, dropSound, badActivation, badRetry, booted, freed>>

\* The original is answered in time: Completed.
Answered ==
    /\ orig = "sent" /\ Apply /\ orig' = "done"
    /\ UNCHANGED <<alloc, tomb, unres, open, foreign, appeared, q, nonce, snap, inv, t, entered, dropEvidence, dropSound, badActivation, badRetry, booted, freed>>

\* Its deadline expires: Uncertain, and its copy stays in flight.
TimedOut ==
    /\ orig = "sent" /\ orig' = "late" /\ unres' = TRUE
    /\ UNCHANGED <<alloc, device, tomb, open, foreign, appeared, q, nonce, snap, inv, t, entered, dropEvidence, dropSound, badActivation, badRetry, booted, freed>>

\* The delayed original reaches the provider, at any later time.
DelayedOriginal ==
    /\ orig = "late" /\ Apply /\ orig' = "done"
    /\ UNCHANGED <<alloc, tomb, unres, open, foreign, appeared, q, nonce, snap, inv, t, entered, dropEvidence, dropSound, badActivation, badRetry, booted, freed>>

\* The gate admits the exact repeat: without a quarantine as any call, and
\* under UO alone by the reconciliation exception.
GateAdmitsRepeat ==
    /\ ~booted   \* another generation: nothing of the old one is made again
    /\ \/ q = {} /\ alloc = "valid"
       \/ /\ q = {"UO"}
          /\ alloc = "valid" \/ Mutation = "exceptionIgnoresAllocation"
          /\ ~inv.foreign \/ Mutation = "exceptionIgnoresForeign"
          /\ Guarantee

Resolves == Guarantee \/ Mutation = "resolveWithoutGuarantee"

\* The exact repeat, answered OK: it resolves the entry where the provider
\* promises safe retry. A tombstoned identity refuses it: nothing changes.
Retry ==
    /\ unres /\ GateAdmitsRepeat /\ ~(Guarantee /\ tomb)
    /\ device' = "present" /\ open' = TRUE
    /\ unres' = IF Resolves THEN FALSE ELSE unres
    /\ badActivation' = (badActivation \/ alloc # "valid")
    /\ badRetry' = (badRetry \/ (q # {} /\ inv.foreign))
    /\ UNCHANGED <<alloc, tomb, orig, foreign, appeared, q, nonce, snap, inv, t, entered, dropEvidence, dropSound, booted, freed>>

\* The repeat took effect, and the computelet crashed before recording its
\* outcome: the next session reads it back Uncertain (unres stays).
RetryLost ==
    /\ unres /\ GateAdmitsRepeat /\ ~(Guarantee /\ tomb)
    /\ device' = "present" /\ open' = TRUE
    /\ badActivation' = (badActivation \/ alloc # "valid")
    /\ badRetry' = (badRetry \/ (q # {} /\ inv.foreign))
    /\ UNCHANGED <<alloc, tomb, orig, unres, foreign, appeared, q, nonce, snap, inv, t, entered, dropEvidence, dropSound, booted, freed>>

\* The host goes down and is up again.
Reboot ==
    /\ Reboots /\ ~booted /\ booted' = TRUE
    /\ device' = "absent"
    /\ orig' \in IF orig \in {"sent", "late"} THEN {"done", "kept"} ELSE {orig}
    /\ IF Mutation = "rebootResolves" THEN unres' = FALSE /\ open' = FALSE
       ELSE unres' = (unres \/ orig = "sent") /\ UNCHANGED open
    /\ UNCHANGED <<alloc, tomb, freed, foreign, appeared, q, nonce, snap, inv, t, entered, dropEvidence, dropSound, badActivation, badRetry>>

\* The plugin takes up a call that it kept on disk.
Resumed ==
    /\ orig = "kept" /\ (~freed \/ Mutation = "resumesAfterRelease")
    /\ Apply /\ orig' = "done"
    /\ UNCHANGED <<alloc, tomb, booted, freed, unres, open, foreign, appeared, q, nonce, snap, inv, t, entered, dropEvidence, dropSound, badActivation, badRetry>>

\* Central releases the allocation.
Release ==
    /\ alloc = "valid" /\ alloc' = "released"
    /\ UNCHANGED <<device, tomb, orig, unres, open, foreign, appeared, q, nonce, snap, inv, t, entered, dropEvidence, dropSound, badActivation, badRetry, booted, freed>>

\* The computelet detaches the released attachment (cleanup ignores the
\* quarantine): the provider tombstones the identity where it promises safe
\* retry, and the release resolves the entry only then, or in a new boot.
Detach ==
    /\ alloc = "released" /\ (open \/ unres \/ device = "present")
    \* The computelet makes one call of an instance at a time: an attach it
    \* still waits for is answered or timed out first.
    /\ orig # "sent"
    /\ device' = "absent"
    /\ tomb' = (tomb \/ Guarantee)
    /\ open' = FALSE
    /\ freed' = booted
    /\ unres' = IF unres /\ (Guarantee \/ booted \/ Mutation = "releaseWithoutGuarantee") THEN FALSE ELSE unres
    /\ UNCHANGED <<alloc, orig, foreign, appeared, q, nonce, snap, inv, t, entered, dropEvidence, dropSound, badActivation, badRetry, booted>>

ForeignAppears ==
    /\ ~foreign /\ appeared < MaxForeign
    /\ foreign' = TRUE /\ appeared' = appeared + 1
    /\ UNCHANGED <<alloc, device, tomb, orig, unres, open, q, nonce, snap, inv, t, entered, dropEvidence, dropSound, badActivation, badRetry, booted, freed>>

\* An operator removes it (never automatically).
ForeignRemoved ==
    /\ foreign /\ foreign' = FALSE
    /\ UNCHANGED <<alloc, device, tomb, orig, unres, open, appeared, q, nonce, snap, inv, t, entered, dropEvidence, dropSound, badActivation, badRetry, booted, freed>>

\* The computelet takes an inventory: the journal, the host, the nonce the
\* record carries now.
Take ==
    /\ ~snap.valid /\ t < MaxTime
    /\ t' = t + 1
    /\ snap' = [nonce |-> nonce, unres |-> unres, foreign |-> foreign, at |-> t + 1, valid |-> TRUE]
    /\ UNCHANGED <<alloc, device, tomb, orig, unres, open, foreign, appeared, q, nonce, inv, entered, dropEvidence, dropSound, badActivation, badRetry, booted, freed>>

\* It publishes it, possibly long after taking it.
Publish ==
    /\ snap.valid /\ inv' = snap /\ snap' = None
    /\ UNCHANGED <<alloc, device, tomb, orig, unres, open, foreign, appeared, q, nonce, t, entered, dropEvidence, dropSound, badActivation, badRetry, booted, freed>>

\* What the published inventory calls for.
Found == {r \in Reasons : (r = "FM" /\ inv.foreign) \/ (r = "UO" /\ inv.unres)}
Satisfied(r) == (r = "FM" /\ ~inv.foreign) \/ (r = "UO" /\ ~inv.unres)
Fresh == inv.nonce = nonce \/ Mutation = "dropIgnoresNonce"
Dropped ==
    IF ~(inv.valid /\ Fresh) THEN {}
    ELSE IF Mutation = "dropAll" /\ \E r \in q : Satisfied(r) THEN q
    ELSE {r \in q : Satisfied(r)}

\* The scheduler: reasons enter from the published inventory, under a new
\* nonce; each leaves on a fresh snapshot that satisfies it. Nothing changes
\* while the same reasons hold (no nonce churn).
Schedule ==
    LET add == Found \ q
        drop == Dropped \ add
        next == (q \ drop) \cup add
    IN /\ inv.valid /\ next # q
       /\ add # {} => nonce < MaxNonce
       /\ q' = next
       /\ nonce' = IF add # {} THEN nonce + 1 ELSE nonce
       /\ entered' = [r \in Reasons |-> IF r \in add THEN t ELSE entered[r]]
       /\ dropEvidence' = [r \in Reasons |-> IF r \in drop THEN inv.at ELSE dropEvidence[r]]
       /\ dropSound' = [r \in Reasons |-> IF r \in drop THEN Satisfied(r) ELSE dropSound[r]]
       /\ UNCHANGED <<alloc, device, tomb, orig, unres, open, foreign, appeared, snap, inv, t, badActivation, badRetry, booted, freed>>

Next ==
    \/ SendOriginal \/ Answered \/ TimedOut \/ DelayedOriginal
    \/ Retry \/ RetryLost \/ Release \/ Detach \/ Reboot \/ Resumed
    \/ ForeignAppears \/ ForeignRemoved
    \/ Take \/ Publish \/ Schedule

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
TypeOK ==
    /\ alloc \in {"valid", "released"}
    /\ device \in {"absent", "present"}
    /\ orig \in {"none", "sent", "late", "done", "kept"}
    /\ q \subseteq Reasons
    /\ nonce \in 0..MaxNonce

\* The resurrection invariant: an attachment the provider holds is either
\* allocated or counted by the journal (open, or uncertain). A delayed
\* original never brings back what a resolved entry and a detach released.
NoUnaccountedDevice == device = "present" => (alloc = "valid" \/ open \/ unres)

\* The reconciliation exception sets up only what a valid allocation holds.
NoActivationWithoutAllocation == ~badActivation

\* ForeignMachines gains no bypass: no repeat runs under quarantine while
\* the published inventory reports a foreign machine.
NoBypassWithForeign == ~badRetry

\* A reason leaves only on a snapshot taken after it entered (its nonce),
\* which showed it satisfied: a stale inventory never clears a
\* re-quarantine, and resolving one reason clears no other.
ReasonsLeaveOnFreshEvidence ==
    \A r \in Reasons : (r \notin q /\ entered[r] > 0) => (dropEvidence[r] > entered[r] /\ dropSound[r])
=============================================================================
