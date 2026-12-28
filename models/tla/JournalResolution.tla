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
(*   - the runtime's list may show that a call took effect whose answer    *)
(*     was lost. It resolves the entry, which stays open: a release is     *)
(*     still to come. Again under the promise only, as a copy of the call  *)
(*     may still be on its way. The list was asked for after the call was  *)
(*     given up, and what it says may be old when the journal takes it;    *)
(*   - the computelet's inventory snapshots the journal and the host (a    *)
(*     foreign machine may appear or go at any time) and echoes the        *)
(*     record's nonce; a snapshot may be published late (stale);           *)
(*   - the scheduler adds ForeignMachines (FM) and UnresolvedOperations    *)
(*     (UO) from the published inventory, under a new nonce when a reason  *)
(*     enters, and drops each reason only on a snapshot echoing the        *)
(*     current nonce that satisfies it;                                    *)
(*   - an uncertain entry holds the host (UO) only if what it may still    *)
(*     bring is not counted: that of a machine, or of an attachment whose  *)
(*     allocation was released. Any other holds its VM alone, and the host *)
(*     takes others (HostAllocationSpec.HoldsHost);                        *)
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
(* With Machine, the attachment is a machine and the attach its            *)
(* CreateMachine or PrepareMigration, at a runtime that promises nothing.  *)
(* DeleteMachine, answered OK or NotFound, bars the id: no create of it,   *)
(* however late, makes a machine, so the answer resolves the entry in any  *)
(* boot. The bar is only in the memory of the runtime's process. That is   *)
(* enough:                                                                 *)
(*                                                                         *)
(*   - the process may restart once. The machine runs on. A call that is   *)
(*     on its way dies with the process, but for what it wrote to disk     *)
(*     (a create that was begun), which the delete removes;                *)
(*   - a call whose caller still waits may be sent again to the new        *)
(*     process, so the computelet deletes only after the call ended;       *)
(*   - the answer of the delete may be lost: that resolves nothing, and it *)
(*     is made again.                                                      *)
(*                                                                         *)
(* The list of a runtime that shows the machine resolves its create too,   *)
(* whenever it was asked for.                                              *)
(*                                                                         *)
(* With MaxRepeats > 0 the computelet also repeats an attach that was      *)
(* answered, as it does for every running machine at each resync. A repeat *)
(* may be answered, time out, or lose its caller to a crash; its copy may  *)
(* then arrive at any later time, also after the release. So its intent is *)
(* on record before it is sent, like that of any call. Of entries that say *)
(* the same, only the newest answered one is needed. The order in which    *)
(* the older one goes:                                                     *)
(*                                                                         *)
(*   1. the outcome of the repeat is appended to the journal and synced.   *)
(*      Until then the older entry stays;                                  *)
(*   2. a later compaction writes a new file without the older entry,      *)
(*      syncs it, renames it over the journal, and syncs the directory     *)
(*      (Replaced). The entry leaves the memory with the file, not before. *)
(*                                                                         *)
(* A crash before 1 leaves the older entry and the intent, which reads     *)
(* back Uncertain. A crash between 1 and 2, or in 2 before the rename,     *)
(* leaves both answered entries: a release closes both, and the next       *)
(* compaction drops one. A crash after the rename leaves the newer one.    *)
(* None leaves neither. An entry without an answer replaces nothing, and   *)
(* is never replaced.                                                      *)
(*                                                                         *)
(* Mutation drops one check:                                               *)
(*   resolveWithoutGuarantee  a repeat resolves without the promise        *)
(*   releaseWithoutGuarantee  a detach resolves without the promise        *)
(*   listedWithoutGuarantee   the list resolves without the promise        *)
(*   listedCloses             the list closes the entry that it resolves   *)
(*   exceptionIgnoresAllocation  the exception skips the allocation check  *)
(*   exceptionIgnoresForeign  the exception skips the foreign evidence     *)
(*   dropIgnoresNonce         a reason drops on a stale snapshot           *)
(*   dropAll                  a satisfied reason drops every reason        *)
(*   noTombstone              the provider promises, and keeps no tombstone *)
(*   rebootResolves           the reboot alone resolves and closes the entry *)
(*   resumesAfterRelease      a plugin takes a kept call up after its release, *)
(*                            or a runtime a create that it kept on disk   *)
(*   notFoundBarsNothing      a delete that finds no machine does not bar the id *)
(*   lateCallOutlivesProcess  a call that timed out reaches the next process  *)
(*   deletesBeforeTheCallEnds the computelet deletes while the create still waits *)
(*   lostAnswerResolves       a delete without an answer resolves the entry *)
(*   repeatRecordsNothing     a repeat of an answered attach has no intent *)
(*   answeredReplacesUncertain  an answered entry replaces an uncertain one *)
(*   replacesBeforeAnswer     the older entry goes once the repeat is begun *)
(*   holdsVMAlone             no uncertain entry holds the host             *)
(*   replacesInMemoryOnly     the older entry leaves the memory, not the file *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANTS
    Guarantee,   \* the provider lists the attach in eri.ectobase.dev/safe-retry
    MaxNonce,    \* bound on the nonces the scheduler mints
    MaxForeign,  \* bound on foreign machines appearing
    MaxTime,     \* bound on the logical clock of snapshots
    Reboots,     \* TRUE: the host may reboot once
    Machine,     \* TRUE: a machine at a MachineRuntime, without the promise
    MaxRepeats,  \* bound on the repeats of an attach that is not uncertain alone
    Mutation

Reasons == {"FM", "UO"}
None == [nonce |-> 0, unres |-> FALSE, foreign |-> FALSE, at |-> 0, valid |-> FALSE]

VARIABLES
    alloc,      \* "valid" | "released": central's allocation of the attachment
    device,     \* "absent" | "present": the attachment at the provider
    tomb,       \* the provider tombstoned the attachment's identity: for a volume, it has a release with a higher order on record
    orig,       \* the original attach: "none" | "sent" | "late" | "done" | "kept" (on disk, over a reboot or a restart)
    booted,     \* the host rebooted
    freed,      \* the plugin answered the release in the new boot; a runtime, in any
    barred,     \* the runtime's process remembers that the id was deleted
    restarted,  \* the runtime's process restarted
    seen,       \* the entries that a list resolves which shows the attachment, 0 for the original's;
                \* the journal has not taken it yet
    unres,      \* the journal holds the attach Uncertain, unresolved
    open,       \* the journal counts the attachment open
    known,      \* with repeats: the original's entry says that it was answered OK
    rep,        \* per repeat, its call, as orig
    ent,        \* per repeat, its entry: "none" | "pending" | "uncertain" | "answered" |
                \* "hidden" (in the file, not in memory) | "listed" (resolved by a list, open) |
                \* "gone" (closed or replaced)
    told,       \* an attach is on record as answered OK, and none was released since
    let,        \* a release was answered, and settled every entry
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

runtime == <<barred, restarted, seen>>
repeats == <<known, rep, ent, told, let>>
vars == <<repeats, alloc, device, tomb, orig, booted, freed, runtime, unres, open, foreign, appeared, q, nonce, snap, inv, t,
          entered, dropEvidence, dropSound, badActivation, badRetry>>

Rs == 1..MaxRepeats
Sent == orig = "sent" \/ \E r \in Rs : rep[r] = "sent"
\* What the journal says, of all its entries.
Open == open \/ \E r \in Rs : ent[r] \in {"pending", "uncertain", "answered", "listed"}
Unres == unres \/ \E r \in Rs : ent[r] = "uncertain"

Init ==
    /\ known = FALSE
    /\ rep = [r \in Rs |-> "none"]
    /\ ent = [r \in Rs |-> "none"]
    /\ told = FALSE
    /\ let = FALSE
    /\ alloc = "valid"
    /\ device = "absent"
    /\ tomb = FALSE
    /\ orig = "none"
    /\ booted = FALSE
    /\ freed = FALSE
    /\ barred = FALSE
    /\ restarted = FALSE
    /\ seen = {}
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
\* up again where it promises safe retry, and a runtime makes no machine of an id
\* that it remembers as deleted.
Apply == IF barred THEN UNCHANGED device
         ELSE IF Guarantee /\ tomb /\ Mutation # "noTombstone" THEN UNCHANGED device ELSE device' = "present"

\* The computelet sends the original attach: the gate admits it with a
\* valid allocation and no quarantine.
SendOriginal ==
    /\ orig = "none" /\ alloc = "valid" /\ q = {} /\ ~booted
    /\ orig' = "sent" /\ open' = TRUE
    /\ UNCHANGED <<repeats, runtime, alloc, device, tomb, unres, foreign, appeared, q, nonce, snap, inv, t, entered, dropEvidence, dropSound, badActivation, badRetry, booted, freed>>

\* The original is answered in time: Completed.
Answered ==
    /\ orig = "sent" /\ Apply /\ orig' = "done"
    /\ known' = (MaxRepeats > 0) /\ told' = (MaxRepeats > 0)
    /\ UNCHANGED <<rep, ent, let>>
    /\ UNCHANGED <<runtime, alloc, tomb, unres, open, foreign, appeared, q, nonce, snap, inv, t, entered, dropEvidence, dropSound, badActivation, badRetry, booted, freed>>

\* Its deadline expires: Uncertain, and its copy stays in flight.
TimedOut ==
    /\ orig = "sent" /\ orig' = "late" /\ unres' = TRUE
    /\ UNCHANGED <<repeats, runtime, alloc, device, tomb, open, foreign, appeared, q, nonce, snap, inv, t, entered, dropEvidence, dropSound, badActivation, badRetry, booted, freed>>

\* The delayed original reaches the provider, at any later time.
DelayedOriginal ==
    /\ orig = "late" /\ Apply /\ orig' = "done"
    /\ UNCHANGED <<repeats, runtime, alloc, tomb, unres, open, foreign, appeared, q, nonce, snap, inv, t, entered, dropEvidence, dropSound, badActivation, badRetry, booted, freed>>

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
    /\ \A r \in Rs : rep[r] # "sent"
    /\ known' = (MaxRepeats > 0) /\ told' = (MaxRepeats > 0)
    \* It resolves every uncertain entry of its key.
    /\ ent' = [r \in Rs |-> IF ent[r] = "uncertain" /\ Resolves THEN "gone" ELSE ent[r]]
    /\ UNCHANGED <<rep, let>>
    /\ device' = "present" /\ open' = TRUE
    /\ unres' = IF Resolves THEN FALSE ELSE unres
    /\ badActivation' = (badActivation \/ alloc # "valid")
    /\ badRetry' = (badRetry \/ (q # {} /\ inv.foreign))
    /\ UNCHANGED <<runtime, alloc, tomb, orig, foreign, appeared, q, nonce, snap, inv, t, entered, dropEvidence, dropSound, booted, freed>>

\* The repeat took effect, and the computelet crashed before recording its
\* outcome: the next session reads it back Uncertain (unres stays).
RetryLost ==
    /\ unres /\ GateAdmitsRepeat /\ ~(Guarantee /\ tomb)
    /\ \A r \in Rs : rep[r] # "sent"
    /\ device' = "present" /\ open' = TRUE
    /\ badActivation' = (badActivation \/ alloc # "valid")
    /\ badRetry' = (badRetry \/ (q # {} /\ inv.foreign))
    /\ UNCHANGED <<repeats, runtime, alloc, tomb, orig, unres, foreign, appeared, q, nonce, snap, inv, t, entered, dropEvidence, dropSound, booted, freed>>

\* The runtime's process restarts, and forgets. The machine runs on.
RuntimeRestart ==
    /\ Machine /\ ~restarted /\ restarted' = TRUE /\ barred' = FALSE
    /\ orig' \in CASE orig = "sent" -> {"sent", "kept"}
                    [] orig = "late" -> IF Mutation = "lateCallOutlivesProcess" THEN {"late"} ELSE {"done", "kept"}
                    [] OTHER -> {orig}
    /\ unres' = (unres \/ (orig = "sent" /\ orig' = "kept"))
    /\ rep' \in {f \in [Rs -> {"none", "sent", "late", "done", "kept"}] : \A r \in Rs :
                  f[r] \in CASE rep[r] = "sent" -> {"sent", "kept"} [] rep[r] = "late" -> {"done", "kept"} [] OTHER -> {rep[r]}}
    /\ ent' = [r \in Rs |-> IF rep[r] = "sent" /\ rep'[r] = "kept" /\ ent[r] = "pending" THEN "uncertain" ELSE ent[r]]
    /\ UNCHANGED <<known, told, let>>
    /\ UNCHANGED <<seen, alloc, device, tomb, booted, freed, open, foreign, appeared, q, nonce, snap, inv, t, entered, dropEvidence, dropSound, badActivation, badRetry>>

\* The entries that the next process reads from the file.
Reloaded == [r \in Rs |-> CASE ent[r] = "pending" -> "uncertain" [] ent[r] = "hidden" -> "answered" [] OTHER -> ent[r]]

\* The host goes down and is up again.
Reboot ==
    /\ Reboots /\ ~booted /\ booted' = TRUE
    /\ device' = "absent" /\ barred' = FALSE /\ seen' = {}
    /\ orig' \in IF orig \in {"sent", "late"} THEN {"done", "kept"} ELSE {orig}
    /\ rep' \in {f \in [Rs -> {"none", "sent", "late", "done", "kept"}] : \A r \in Rs :
                  f[r] \in IF rep[r] \in {"sent", "late"} THEN {"done", "kept"} ELSE {rep[r]}}
    /\ ent' = Reloaded /\ UNCHANGED <<known, told, let>>
    /\ IF Mutation = "rebootResolves" THEN unres' = FALSE /\ open' = FALSE
       ELSE unres' = (unres \/ orig = "sent") /\ UNCHANGED open
    /\ UNCHANGED <<restarted, alloc, tomb, freed, foreign, appeared, q, nonce, snap, inv, t, entered, dropEvidence, dropSound, badActivation, badRetry>>

\* The plugin takes up a call that it kept on disk.
Resumed ==
    /\ orig = "kept" /\ (~freed \/ Mutation = "resumesAfterRelease")
    /\ Apply /\ orig' = "done"
    /\ UNCHANGED <<repeats, runtime, alloc, tomb, booted, freed, unres, open, foreign, appeared, q, nonce, snap, inv, t, entered, dropEvidence, dropSound, badActivation, badRetry>>

\* Central releases the allocation.
Release ==
    /\ alloc = "valid" /\ alloc' = "released"
    /\ UNCHANGED <<repeats, runtime, device, tomb, orig, unres, open, foreign, appeared, q, nonce, snap, inv, t, entered, dropEvidence, dropSound, badActivation, badRetry, booted, freed>>

\* The computelet detaches the released attachment (cleanup ignores the
\* quarantine): the provider tombstones the identity where it promises safe
\* retry, and the release resolves the entry only then, or in a new boot.
Detach ==
    /\ alloc = "released" /\ (Open \/ Unres \/ device = "present")
    \* The computelet makes one call of an instance at a time: an attach it
    \* still waits for is answered or timed out first.
    /\ ~Sent \/ Mutation = "deletesBeforeTheCallEnds"
    /\ UNCHANGED rep
    /\ tomb' = (tomb \/ Guarantee)
    \* Without an answer, a delete may have taken effect or not.
    /\ \E answered, done \in (IF Machine THEN BOOLEAN ELSE {TRUE}) :
          /\ answered => done
          /\ IF done
             THEN /\ device' = "absent"
                  /\ freed' = (booted \/ Machine)
                  /\ barred' = (barred \/ (Machine /\ ~(Mutation = "notFoundBarsNothing" /\ device = "absent")))
             ELSE UNCHANGED <<device, freed, barred>>
          /\ IF answered \/ Mutation = "lostAnswerResolves"
             THEN LET settles == Guarantee \/ booted \/ Machine \/ Mutation = "releaseWithoutGuarantee"
                  IN /\ open' = FALSE
                     /\ unres' = IF settles THEN FALSE ELSE unres
                     /\ ent' = [r \in Rs |-> IF ent[r] \in {"answered", "listed"} \/ (ent[r] = "uncertain" /\ settles) THEN "gone" ELSE ent[r]]
                     /\ known' = FALSE /\ told' = FALSE
                     /\ let' = (MaxRepeats > 0 /\ (settles \/ ~Unres))
             ELSE UNCHANGED <<open, unres, ent, known, told, let>>
    /\ UNCHANGED <<restarted, seen, alloc, orig, foreign, appeared, q, nonce, snap, inv, t, entered, dropEvidence, dropSound, badActivation, badRetry, booted>>

-----------------------------------------------------------------------------
(* The runtime's list *)

\* The runtime answers a list that was asked for once these calls were given up. It
\* shows the attachment. For a machine, a call that still waits counts too.
Listed ==
    /\ seen = {} /\ device = "present"
    /\ Guarantee \/ Machine \/ Mutation = "listedWithoutGuarantee"
    /\ seen' = {e \in {0} \cup Rs : IF e = 0 THEN unres \/ (Machine /\ orig = "sent")
                                   ELSE ent[e] = "uncertain" \/ (Machine /\ ent[e] = "pending")}
    /\ seen' # {}
    /\ UNCHANGED <<repeats, barred, restarted, alloc, device, tomb, orig, booted, freed, unres, open, foreign, appeared, q, nonce, snap, inv, t, entered, dropEvidence, dropSound, badActivation, badRetry>>

\* The journal takes it, at any later time: what is still uncertain is resolved, and
\* stays open.
ListTaken ==
    /\ seen # {} /\ seen' = {}
    /\ unres' = (unres /\ 0 \notin seen)
    /\ open' = (open /\ ~(Mutation = "listedCloses" /\ unres /\ 0 \in seen))
    /\ ent' = [r \in Rs |-> IF r \in seen /\ ent[r] = "uncertain" THEN "listed" ELSE ent[r]]
    /\ UNCHANGED <<known, rep, told, let, barred, restarted, alloc, device, tomb, orig, booted, freed, foreign, appeared, q, nonce, snap, inv, t, entered, dropEvidence, dropSound, badActivation, badRetry>>

-----------------------------------------------------------------------------
(* The repeat of an attach that was answered, or that is not uncertain alone *)

\* The computelet sends it, one call at a time, its intent on record.
SendRepeat(r) ==
    /\ rep[r] = "none" /\ (r > 1 => rep[r - 1] # "none")
    /\ orig # "none" /\ ~Sent /\ Open
    /\ GateAdmitsRepeat /\ (q # {} => Unres)
    /\ rep' = [rep EXCEPT ![r] = "sent"]
    /\ LET e == [ent EXCEPT ![r] = IF Mutation = "repeatRecordsNothing" THEN "none" ELSE "pending"]
       IN IF Mutation = "replacesBeforeAnswer"
          THEN /\ ent' = [x \in Rs |-> IF e[x] = "answered" THEN "gone" ELSE e[x]]
               /\ known' = FALSE /\ open' = (open /\ (unres \/ ~known))
          ELSE ent' = e /\ UNCHANGED <<known, open>>
    /\ UNCHANGED <<runtime, told, let, alloc, device, tomb, orig, booted, freed, unres, foreign, appeared, q, nonce, snap, inv, t, entered, dropEvidence, dropSound, badActivation, badRetry>>

\* It is answered OK: its outcome is on record, and the older entry still is too.
\* Where the provider promises safe retry, it resolves every uncertain entry.
RepeatAnswered(r) ==
    /\ rep[r] = "sent" /\ Apply /\ rep' = [rep EXCEPT ![r] = "done"]
    /\ IF Mutation = "repeatRecordsNothing"
       THEN UNCHANGED <<ent, told, known, open, unres>>
       ELSE /\ ent' = [x \in Rs |-> IF x = r THEN "answered" ELSE IF Guarantee /\ ent[x] = "uncertain" THEN "gone" ELSE ent[x]]
            /\ unres' = (unres /\ ~Guarantee)
            /\ told' = TRUE /\ UNCHANGED <<known, open>>
    /\ UNCHANGED <<runtime, let, alloc, tomb, orig, booted, freed, foreign, appeared, q, nonce, snap, inv, t, entered, dropEvidence, dropSound, badActivation, badRetry>>

\* Its deadline expires. The computelet still runs, and records it Uncertain, also
\* without an intent.
RepeatTimedOut(r) ==
    /\ rep[r] = "sent" /\ rep' = [rep EXCEPT ![r] = "late"]
    /\ ent' = [ent EXCEPT ![r] = "uncertain"]
    /\ UNCHANGED <<runtime, known, told, let, alloc, device, tomb, orig, booted, freed, unres, open, foreign, appeared, q, nonce, snap, inv, t, entered, dropEvidence, dropSound, badActivation, badRetry>>

\* The computelet crashes, at any time while a repeat is under way or an older entry
\* is not in memory any more. The next one knows what the file says.
Crash ==
    /\ MaxRepeats > 0 /\ orig # "sent"
    /\ \E r \in Rs : rep[r] = "sent" \/ ent[r] = "hidden"
    /\ rep' = [r \in Rs |-> IF rep[r] = "sent" THEN "late" ELSE rep[r]]
    /\ ent' = Reloaded /\ seen' = {}
    /\ UNCHANGED <<barred, restarted, known, told, let, alloc, device, tomb, orig, booted, freed, unres, open, foreign, appeared, q, nonce, snap, inv, t, entered, dropEvidence, dropSound, badActivation, badRetry>>

\* The copy of a repeat reaches the provider late.
DelayedRepeat(r) ==
    /\ \/ rep[r] = "late"
       \/ rep[r] = "kept" /\ (~freed \/ Mutation = "resumesAfterRelease")
    /\ Apply /\ rep' = [rep EXCEPT ![r] = "done"]
    /\ UNCHANGED <<runtime, known, ent, told, let, alloc, tomb, orig, booted, freed, unres, open, foreign, appeared, q, nonce, snap, inv, t, entered, dropEvidence, dropSound, badActivation, badRetry>>

\* A compaction drops an answered entry of which a newer answered one is on record.
Replaced ==
    /\ \/ /\ open /\ ((known /\ ~unres) \/ (unres /\ Mutation = "answeredReplacesUncertain"))
          /\ Mutation # "replacesInMemoryOnly"
          /\ \E r \in Rs : ent[r] = "answered"
          /\ open' = FALSE /\ known' = FALSE /\ unres' = FALSE /\ UNCHANGED ent
       \/ /\ \E r \in Rs :
                /\ ent[r] = "answered" \/ (ent[r] = "uncertain" /\ Mutation = "answeredReplacesUncertain")
                /\ \E n \in Rs : n > r /\ ent[n] = "answered"
                /\ ent' = [ent EXCEPT ![r] = IF Mutation = "replacesInMemoryOnly" THEN "hidden" ELSE "gone"]
          /\ UNCHANGED <<open, known, unres>>
    /\ UNCHANGED <<runtime, rep, told, let, alloc, device, tomb, orig, booted, freed, foreign, appeared, q, nonce, snap, inv, t, entered, dropEvidence, dropSound, badActivation, badRetry>>

-----------------------------------------------------------------------------
ForeignAppears ==
    /\ ~foreign /\ appeared < MaxForeign
    /\ foreign' = TRUE /\ appeared' = appeared + 1
    /\ UNCHANGED <<repeats, runtime, alloc, device, tomb, orig, unres, open, q, nonce, snap, inv, t, entered, dropEvidence, dropSound, badActivation, badRetry, booted, freed>>

\* An operator removes it (never automatically).
ForeignRemoved ==
    /\ foreign /\ foreign' = FALSE
    /\ UNCHANGED <<repeats, runtime, alloc, device, tomb, orig, unres, open, appeared, q, nonce, snap, inv, t, entered, dropEvidence, dropSound, badActivation, badRetry, booted, freed>>

\* The computelet takes an inventory: the journal, the host, the nonce the
\* record carries now.
Take ==
    /\ ~snap.valid /\ t < MaxTime
    /\ t' = t + 1
    /\ snap' = [nonce |-> nonce, unres |-> Unres, foreign |-> foreign, at |-> t + 1, valid |-> TRUE]
    /\ UNCHANGED <<repeats, runtime, alloc, device, tomb, orig, unres, open, foreign, appeared, q, nonce, inv, entered, dropEvidence, dropSound, badActivation, badRetry, booted, freed>>

\* It publishes it, possibly long after taking it.
Publish ==
    /\ snap.valid /\ inv' = snap /\ snap' = None
    /\ UNCHANGED <<repeats, runtime, alloc, device, tomb, orig, unres, open, foreign, appeared, q, nonce, t, entered, dropEvidence, dropSound, badActivation, badRetry, booted, freed>>

\* What an uncertain entry may still bring is not counted in the record.
Uncounted == Machine \/ alloc = "released"
HoldsHost == inv.unres /\ Uncounted /\ Mutation # "holdsVMAlone"
\* What the published inventory calls for.
Found == {r \in Reasons : (r = "FM" /\ inv.foreign) \/ (r = "UO" /\ HoldsHost)}
Satisfied(r) == (r = "FM" /\ ~inv.foreign) \/ (r = "UO" /\ ~HoldsHost)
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
       /\ UNCHANGED <<repeats, runtime, alloc, device, tomb, orig, unres, open, foreign, appeared, snap, inv, t, badActivation, badRetry, booted, freed>>

Next ==
    \/ SendOriginal \/ Answered \/ TimedOut \/ DelayedOriginal
    \/ Retry \/ RetryLost \/ Release \/ Detach \/ Reboot \/ Resumed \/ RuntimeRestart
    \/ \E r \in Rs : SendRepeat(r) \/ RepeatAnswered(r) \/ RepeatTimedOut(r) \/ DelayedRepeat(r)
    \/ Listed \/ ListTaken \/ Crash \/ Replaced
    \/ ForeignAppears \/ ForeignRemoved
    \/ Take \/ Publish \/ Schedule

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
TypeOK ==
    /\ alloc \in {"valid", "released"}
    /\ device \in {"absent", "present"}
    /\ orig \in {"none", "sent", "late", "done", "kept"}
    /\ barred \in BOOLEAN /\ restarted \in BOOLEAN
    /\ rep \in [Rs -> {"none", "sent", "late", "done", "kept"}]
    /\ ent \in [Rs -> {"none", "pending", "uncertain", "answered", "hidden", "listed", "gone"}]
    /\ seen \subseteq {0} \cup Rs
    /\ known \in BOOLEAN /\ told \in BOOLEAN /\ let \in BOOLEAN
    /\ q \subseteq Reasons
    /\ nonce \in 0..MaxNonce

\* The resurrection invariant: an attachment the provider holds is either
\* allocated or counted by the journal (open, or uncertain). A delayed
\* original never brings back what a resolved entry and a detach released.
NoUnaccountedDevice == device = "present" => (alloc = "valid" \/ Open \/ Unres)

\* While an attach is known to have been answered and nothing was released, the
\* journal says so: a plugin that lost its state is told by it (M5 contracts, 13.17.13).
AnswerRemembered == told => known \/ \E r \in Rs : ent[r] = "answered"

\* A release that settled everything leaves nothing open, also after a crash.
ReleasedStaysClosed == let => ~Open

\* The reconciliation exception sets up only what a valid allocation holds.
NoActivationWithoutAllocation == ~badActivation

\* ForeignMachines gains no bypass: no repeat runs under quarantine while
\* the published inventory reports a foreign machine.
NoBypassWithForeign == ~badRetry

\* Once the scheduler has dealt with an inventory, the host takes no VM while a call of it
\* may bring what is not counted.
UncountedHoldsHost == (inv.valid /\ Found \subseteq q /\ inv.unres /\ Uncounted) => "UO" \in q

\* A reason leaves only on a snapshot taken after it entered (its nonce),
\* which showed it satisfied: a stale inventory never clears a
\* re-quarantine, and resolving one reason clears no other.
ReasonsLeaveOnFreshEvidence ==
    \A r \in Reasons : (r \notin q /\ entered[r] > 0) => (dropEvidence[r] > entered[r] /\ dropSound[r])
=============================================================================
