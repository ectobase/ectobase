----------------------------- MODULE Migration -----------------------------
(***************************************************************************)
(* One live migration of a Machine from epoch 1 (the source copy) to epoch *)
(* 2 (the target copy), following the code's ordering:                    *)
(*  - central lifecycle: internal/controllers/lifecycle/migrate.go         *)
(*    (driveLive, handOff, switchOver, advanceTo, startRollback,           *)
(*    finishRollback, awaitOutcome, fenceBeforeEnd) and migration.go       *)
(*    (RollbackCause, HandOffOutcome);                                     *)
(*  - computelet: pkg/computelet/migration.go (prepare, migrateSource,     *)
(*    answerWithdrawn, MigrationHolds, NeedsPromote, promote);             *)
(*  - Cloud Hypervisor: pkg/migration/relay.go (freeze before Complete,    *)
(*    complete-forwarded, complete-acked, delivered + thaw),               *)
(*    pkg/runtime/migrate_source.go (sendOutcome), migrate_target.go       *)
(*    (a received VM is Created and runs; Promote needs receive-finished), *)
(*    rollforward.go;                                                      *)
(* plus the design's additions ([af] §4.8 T1, plan B B7.4b.13 step 3c):    *)
(* the destination's eligibility, the target's MigrationTargetReady, the   *)
(* TargetRefused rollback cause, and the Promote gate under quarantine,    *)
(* with the journal's uncertain Promote ([af] §4.19).                      *)
(***************************************************************************)
EXTENDS Naturals, TLC

CONSTANTS
    Faults,          \* budget of fault actions
    WithRecovery,    \* the source host can be lost: recovery (fence, epoch 3)
    OperatorJournalResolve,  \* an operator eventually runs `journal resolve`
    PromoteExemptFromUnresolved, \* fix 1 (Migration_fixed)
    FixTombstone,                \* fix 2 (Migration_fixed)
    FixPausedReceive             \* fix 3 (Migration_fixed): the target receives paused

VARIABLES
    \* central: Machine.status
    ph,          \* "Preparing" | "Migrating" | "RollingBack" | "SwitchingOver" | "Ended"
    result,      \* "none" | "Succeeded" | "RolledBack"
    handedOff,   \* status.migration.handedOff recorded
    epoch,       \* Machine.status.epoch: 1 source, 2 target, 3 recovery
    fence,       \* a Fence of epoch 1 exists (covers the kept target too)
    \* the source instance (epoch 1)
    srcSpec,     \* spec.migration: "none" | "handed" | "withdrawn"
    srcRep,      \* status.migration phase: "none" | "Running" | "Succeeded" | "Failed" | "Cancelled"
    srcPruned,   \* the source copy was deleted after the switchover or recovery
    srcCall,     \* the source computelet waits on Migrate's answer
    \* the source runtime (CH) and its relay
    srcVM,       \* "run" | "frozen" | "done" | "dead"
    srcMig,      \* "none" | "pending" | "sending" | "fwd" | "acked" | "failed" | "cancelled"
    complete,    \* the Complete command: "none" | "flight" | "dlv" | "lost"
    okMsg,       \* the target's OK: "none" | "flight" | "dlv" | "lost"
    \* the target instance (epoch 2)
    tgtRole,     \* "Target" | "Active"
    tgtDel,      \* deleted by the rollback (the computelet then deletes the machine)
    tgtEndpoint, \* status.migration.endpoint reported
    mtr,         \* MigrationTargetReady: "unset" | "True" | "False"
    promoted,    \* the Promoted condition
    tgtNet, tgtVol, \* network, volume Promote done
    tgtVM,       \* "none" | "awaiting" | "received" (paused) | "running" | "active" | "dead"
    \* the destination host's allocation record
    elig,        \* "ok" | "overcommit" | "invquar"
    qForeign,    \* the inventory reports a foreign machine
    promUnres,   \* the journal holds an uncertain Promote
    \* recovery
    srcLost, recVM,
    manual,      \* the operator's compute.ectobase.dev/recover annotation
    budget

vars == <<ph, result, handedOff, epoch, fence, srcSpec, srcRep, srcPruned, srcCall,
          srcVM, srcMig, complete, okMsg, tgtRole, tgtDel, tgtEndpoint, mtr, promoted,
          tgtNet, tgtVol, tgtVM, elig, qForeign, promUnres, srcLost, recVM, manual, budget>>

central == <<ph, result, handedOff, epoch, fence>>
srcObj == <<srcSpec, srcRep, srcPruned, srcCall>>
srcRt == <<srcVM, srcMig, complete, okMsg>>
tgtObj == <<tgtRole, tgtDel, tgtEndpoint, mtr, promoted, tgtNet, tgtVol, tgtVM>>
dest == <<elig, qForeign, promUnres>>
other == <<srcLost, recVM, manual, budget>>

Init ==
    /\ ph = "Preparing" /\ result = "none" /\ handedOff = FALSE /\ epoch = 1 /\ fence = FALSE
    /\ srcSpec = "none" /\ srcRep = "none" /\ srcPruned = FALSE /\ srcCall = FALSE
    /\ srcVM = "run" /\ srcMig = "none" /\ complete = "none" /\ okMsg = "none"
    /\ tgtRole = "Target" /\ tgtDel = FALSE /\ tgtEndpoint = FALSE /\ mtr = "unset"
    /\ promoted = FALSE /\ tgtNet = FALSE /\ tgtVol = FALSE /\ tgtVM = "none"
    /\ elig = "ok" /\ qForeign = FALSE /\ promUnres = FALSE
    /\ srcLost = FALSE /\ recVM = "none" /\ manual = FALSE /\ budget = Faults

\* The point of no return ([af] §4.8 T1): Complete may have left the source, or
\* central advanced the epoch. Both are stable: srcMig never leaves {fwd,
\* acked}, and epoch 2 is final.
PNR == srcMig \in {"fwd", "acked"} \/ epoch = 2

-----------------------------------------------------------------------------
(* Central's lifecycle controller.                                          *)
Active == ph \in {"Preparing", "Migrating", "RollingBack", "SwitchingOver"}
SourceSucceeded == srcRep = "Succeeded" /\ handedOff
TargetRefused == mtr = "False"           \* the new cause (B7.4b.13 step 3c)
\* The source epoch's recovery trigger: its host is lost.
Trigger == WithRecovery /\ (srcLost \/ manual)

\* RollbackCause, in the code's order; time-outs and cancellation may fire at
\* any moment (the attempt's clock, the trigger annotation's removal).
RollbackCause ==
    /\ ~SourceSucceeded
    /\ \/ Trigger
       \/ TargetRefused
       \/ handedOff /\ srcRep \in {"Failed", "Cancelled"}
       \/ TRUE                           \* timeout or cancel: nondeterministic

\* driveLive: the hand-off. The endpoint is recorded with the move to Migrating.
HandOff ==
    /\ ph = "Preparing" /\ tgtEndpoint /\ mtr = "True" /\ ~Trigger
    /\ ph' = "Migrating" /\ handedOff' = TRUE
    /\ UNCHANGED <<result, epoch, fence, srcObj, srcRt, tgtObj, dest, other>>

\* handOff / handOffAgain: the endpoint applied to the source's spec.
DeliverHandOff ==
    /\ ph = "Migrating" /\ handedOff /\ srcSpec = "none" /\ ~srcPruned
    /\ srcSpec' = "handed"
    /\ UNCHANGED <<central, srcRep, srcPruned, srcCall, srcRt, tgtObj, dest, other>>

\* switchOver: the source reported Succeeded for the endpoint it was handed.
SwitchOver ==
    /\ ph \in {"Migrating", "RollingBack"} /\ SourceSucceeded
    /\ ph = "RollingBack" => ~fence      \* awaitOutcome: a Fence forbids rolling forward
    /\ ph' = "SwitchingOver"
    /\ UNCHANGED <<result, handedOff, epoch, fence, srcObj, srcRt, tgtObj, dest, other>>

\* advanceTo: status.epoch becomes the target's.
Advance ==
    /\ ph = "SwitchingOver" /\ epoch = 1
    /\ epoch' = 2
    /\ UNCHANGED <<ph, result, handedOff, fence, srcObj, srcRt, tgtObj, dest, srcLost, recVM, manual, budget>>

\* The instance controller: the target's role turns Active; the source epoch
\* is pruned.
RoleActive ==
    /\ epoch = 2 /\ tgtRole = "Target"
    /\ tgtRole' = "Active"
    /\ UNCHANGED <<central, srcObj, srcRt, tgtDel, tgtEndpoint, mtr, promoted, tgtNet,
                   tgtVol, tgtVM, dest, other>>

PruneSource ==
    /\ epoch \in {2, 3} /\ ~srcPruned
    /\ srcPruned' = TRUE
    /\ UNCHANGED <<central, srcSpec, srcRep, srcCall, srcRt, tgtObj, dest, other>>

\* switchedOver: the attempt ends once the target runs.
EndSucceeded ==
    /\ ph = "SwitchingOver" /\ epoch = 2 /\ promoted
    /\ ph' = "Ended" /\ result' = "Succeeded"
    /\ UNCHANGED <<handedOff, epoch, fence, srcObj, srcRt, tgtObj, dest, other>>

StartRollback ==
    /\ ph \in {"Preparing", "Migrating"} /\ RollbackCause
    /\ ~(ph = "Migrating" /\ SourceSucceeded)
    /\ ph' = "RollingBack"
    /\ UNCHANGED <<result, handedOff, epoch, fence, srcObj, srcRt, tgtObj, dest, other>>

\* finishRollback without a hand-off: withdraw, delete the target, end.
WithdrawPlain ==
    /\ ph = "RollingBack" /\ ~handedOff /\ srcSpec # "none" /\ ~srcPruned
    /\ srcSpec' = "none"
    /\ UNCHANGED <<central, srcRep, srcPruned, srcCall, srcRt, tgtObj, dest, other>>

DeleteTarget ==
    /\ ph = "RollingBack" /\ ~handedOff /\ ~tgtDel /\ ~Trigger
    /\ tgtDel' = TRUE
    /\ UNCHANGED <<central, srcObj, srcRt, tgtRole, tgtEndpoint, mtr, promoted, tgtNet,
                   tgtVol, tgtVM, dest, other>>

EndRolledBack ==
    /\ ph = "RollingBack" /\ ~handedOff
    /\ srcSpec = "none" \/ srcPruned
    /\ Trigger \/ (tgtDel /\ tgtVM \in {"none", "dead"})   \* epochLeft
    /\ ph' = "Ended" /\ result' = "RolledBack"
    /\ UNCHANGED <<handedOff, epoch, fence, srcObj, srcRt, tgtObj, dest, other>>

\* awaitOutcome: withdraw naming the endpoint; then HandOffOutcome decides.
WithdrawNamed ==
    /\ ph = "RollingBack" /\ handedOff /\ srcSpec # "withdrawn" /\ ~srcPruned
    /\ srcSpec' = "withdrawn"
    /\ UNCHANGED <<central, srcRep, srcPruned, srcCall, srcRt, tgtObj, dest, other>>

OutcomeNone ==
    /\ ph = "RollingBack" /\ handedOff /\ srcSpec = "withdrawn"
    /\ srcRep \in {"Failed", "Cancelled"}
    /\ handedOff' = FALSE
    /\ UNCHANGED <<ph, result, epoch, fence, srcObj, srcRt, tgtObj, dest, other>>

\* awaitOutcome with a recovery trigger: fenceBeforeEnd, then end; the
\* recovery then advances past the burned target epoch.
FenceBeforeEnd ==
    /\ ph = "RollingBack" /\ Trigger /\ ~fence
    /\ fence' = TRUE
    /\ UNCHANGED <<ph, result, handedOff, epoch, srcObj, srcRt, tgtObj, dest, other>>

EndByRecovery ==
    /\ ph = "RollingBack" /\ Trigger /\ (handedOff => fence)
    /\ ph' = "Ended" /\ result' = "RolledBack"
    /\ UNCHANGED <<handedOff, epoch, fence, srcObj, srcRt, tgtObj, dest, other>>

\* Recovery of epoch 1 (not modelled in detail): the Fence is created and
\* enforced (it cuts every holder of epochs up to the attempt's, the kept
\* target's too), then the epoch advances and a new copy boots elsewhere.
RecoveryFence ==
    /\ Trigger /\ ~Active /\ epoch = 1 /\ ~fence
    /\ fence' = TRUE
    /\ UNCHANGED <<ph, result, handedOff, epoch, srcObj, srcRt, tgtObj, dest, other>>

RecoveryAdvance ==
    /\ Trigger /\ ~Active /\ epoch = 1 /\ fence
    /\ epoch' = 3
    /\ UNCHANGED <<ph, result, handedOff, fence, srcObj, srcRt, tgtObj, dest, srcLost, recVM, manual, budget>>

RecoveryBoot ==
    /\ epoch = 3 /\ recVM = "none"
    /\ recVM' = "running"
    /\ UNCHANGED <<central, srcObj, srcRt, tgtObj, dest, srcLost, manual, budget>>

\* The operator's resolution of a stranded Complete that never reached the
\* target (no receive-finished): recover the epoch (docs/operations.md).
OperatorRecover ==
    /\ WithRecovery /\ ~manual /\ epoch = 1
    /\ srcMig = "fwd" /\ complete = "lost" /\ tgtVM \notin {"received", "running", "active"}
    /\ manual' = TRUE
    /\ UNCHANGED <<central, srcObj, srcRt, tgtObj, dest, srcLost, recVM, budget>>

\* The source's host is lost (a partition: its VM may still run).
LoseSourceHost ==
    /\ WithRecovery /\ budget > 0 /\ ~srcLost /\ epoch = 1
    /\ srcLost' = TRUE /\ budget' = budget - 1
    /\ UNCHANGED <<central, srcObj, srcRt, tgtObj, dest, recVM, manual>>

-----------------------------------------------------------------------------
(* The source computelet (migrateSource) and its runtime.                   *)
SrcUp == ~srcLost /\ ~srcPruned

\* A target endpoint the machine does not migrate to yet: Migrate. It is not
\* called again once the instance reports the migration ended.
CallMigrate ==
    /\ SrcUp /\ srcSpec = "handed" /\ ~srcCall
    /\ srcMig \in {"none"}
    /\ srcRep \notin {"Succeeded", "Failed", "Cancelled"}
    /\ srcCall' = TRUE /\ srcMig' = "pending"
    /\ UNCHANGED <<central, srcSpec, srcRep, srcPruned, srcVM, complete, okMsg, tgtObj, dest, other>>

\* The provider runs the Migrate it received; it answers its caller.
ProviderMigrate ==
    /\ srcMig = "pending" /\ srcVM = "run"
    /\ srcMig' = IF tgtVM = "awaiting" THEN "sending" ELSE "failed"
    /\ srcCall' = FALSE
    /\ UNCHANGED <<central, srcSpec, srcRep, srcPruned, srcVM, complete, okMsg, tgtObj, dest, other>>

\* The call's deadline passes; the computelet retries later (Transient).
MigrateTimeout ==
    /\ budget > 0 /\ srcCall
    /\ srcCall' = FALSE /\ budget' = budget - 1
    /\ UNCHANGED <<central, srcSpec, srcRep, srcPruned, srcRt, tgtObj, dest, srcLost, recVM, manual>>

\* What GetMachine shows: a Migrate the provider has not run yet shows nothing.
Seen == IF srcMig = "pending" THEN "none" ELSE srcMig
Phase(m) == CASE m \in {"sending", "fwd"} -> "Running"
              [] m = "acked" -> "Succeeded"
              [] m = "failed" -> "Failed"
              [] m = "cancelled" -> "Cancelled"
              [] OTHER -> "none"

\* The report the computelet writes (migrateSource / answerWithdrawn): the
\* machine's migration; for a withdrawn endpoint with none, Cancelled
\* (NotStartedMessage); an ended report is kept.
ReportSource ==
    /\ SrcUp /\ ~srcCall
    /\ LET notStarted == Seen = "none" /\ srcSpec = "withdrawn"
                         /\ srcRep \notin {"Succeeded", "Failed", "Cancelled"}
           new == IF Seen # "none" THEN Phase(Seen)
                  ELSE IF notStarted THEN "Cancelled" ELSE srcRep
       IN /\ new # srcRep
          /\ srcRep' = new
          \* The fix (Migration_fixed): before answering NotStarted, a
          \* CancelMigration naming the endpoint tombstones it in the provider,
          \* so a Migrate to it that is still on its way is refused.
          /\ srcMig' = IF FixTombstone /\ notStarted /\ srcMig = "pending"
                       THEN "cancelled" ELSE srcMig
    /\ UNCHANGED <<central, srcSpec, srcPruned, srcCall, srcVM, complete, okMsg, tgtObj, dest, other>>

\* A withdrawn or removed endpoint while the migration runs: CancelMigration.
\* A VMM frozen past Complete answers nothing.
CancelMigration ==
    /\ SrcUp /\ srcSpec # "handed" /\ srcMig = "sending"
    /\ srcMig' = "cancelled"
    /\ UNCHANGED <<central, srcObj, srcVM, complete, okMsg, tgtObj, dest, other>>

\* The relay: freeze the source VMM, record complete-forwarded, send Complete.
Forward ==
    /\ srcMig = "sending" /\ srcVM = "run"
    /\ srcVM' = "frozen" /\ srcMig' = "fwd" /\ complete' = "flight"
    /\ UNCHANGED <<central, srcObj, okMsg, tgtObj, dest, srcLost, recVM, manual, budget>>

\* The send fails before Complete (or the freeze does): the source runs on.
SendFails ==
    /\ srcMig = "sending"
    /\ srcMig' = "failed"
    /\ UNCHANGED <<central, srcObj, srcVM, complete, okMsg, tgtObj, dest, other>>

\* Complete reaches the target: CH resumes the guest there (receive-finished).
CompleteArrives ==
    /\ complete = "flight" /\ tgtVM = "awaiting"
    /\ complete' = "dlv" /\ okMsg' = "flight"
    /\ tgtVM' = IF FixPausedReceive THEN "received" ELSE "running"
    /\ UNCHANGED <<central, srcObj, srcVM, srcMig, tgtRole, tgtDel, tgtEndpoint, mtr,
                   promoted, tgtNet, tgtVol, dest, other>>

LoseComplete ==
    /\ complete = "flight" /\ (budget > 0 \/ tgtVM # "awaiting")
    /\ complete' = "lost"
    /\ budget' = IF tgtVM = "awaiting" THEN budget - 1 ELSE budget
    /\ UNCHANGED <<central, srcObj, srcVM, srcMig, okMsg, tgtObj, dest, srcLost, recVM, manual>>

\* The OK comes back: complete-acked, delivered, the VMM thawed to finish:
\* its guest never runs again.
OkArrives ==
    /\ okMsg = "flight"
    /\ okMsg' = "dlv" /\ srcMig' = "acked" /\ srcVM' = IF srcVM = "frozen" THEN "done" ELSE srcVM
    /\ UNCHANGED <<central, srcObj, complete, tgtObj, dest, other>>

LoseOk ==
    /\ budget > 0 /\ okMsg = "flight"
    /\ okMsg' = "lost" /\ budget' = budget - 1
    /\ UNCHANGED <<central, srcObj, srcVM, srcMig, complete, tgtObj, dest, srcLost, recVM, manual>>

\* The operator's roll-forward (rollforward.go): only with receive-finished.
RollForward ==
    /\ srcMig = "fwd" /\ tgtVM \in {"received", "running", "active"}
    /\ srcMig' = "acked"
    /\ UNCHANGED <<central, srcObj, srcVM, complete, okMsg, tgtObj, dest, other>>

\* The pruned source copy: DeleteMachine kills the VMM.
DeleteSourceMachine ==
    /\ srcPruned /\ srcVM # "dead" /\ ~srcLost
    /\ srcVM' = "dead"
    /\ UNCHANGED <<central, srcObj, srcMig, complete, okMsg, tgtObj, dest, other>>

-----------------------------------------------------------------------------
(* The target computelet and the destination's eligibility.                 *)
GateOK == elig = "ok"                                   \* PrepareMigration's gate
PromoteGateOK == elig # "invquar"                        \* §4.8: an inventory quarantine blocks

\* What the inventory reports as unresolved. The fix (Migration_fixed): an
\* uncertain Promote of a committed migration is open completion, not an
\* unresolved operation.
Unresolved == promUnres /\ ~PromoteExemptFromUnresolved

\* reconcileTarget: finalizers, CreateMachine (target mode), PrepareMigration once.
Prepare ==
    /\ tgtRole = "Target" /\ ~tgtDel /\ ~tgtEndpoint /\ GateOK
    /\ tgtVM' = "awaiting" /\ tgtEndpoint' = TRUE
    /\ UNCHANGED <<central, srcObj, srcRt, tgtRole, tgtDel, mtr, promoted, tgtNet, tgtVol, dest, other>>

\* Re-evaluated every resync while it waits (§4.8 Rules).
ReportTargetReady ==
    /\ tgtRole = "Target" /\ ~tgtDel /\ epoch = 1
    /\ LET v == IF GateOK THEN "True" ELSE "False" IN
          /\ (v = "True" => tgtEndpoint)
          /\ mtr # v /\ mtr' = v
    /\ UNCHANGED <<central, srcObj, srcRt, tgtRole, tgtDel, tgtEndpoint, promoted, tgtNet,
                   tgtVol, tgtVM, dest, other>>

\* promote: network, then volume, then the machine, then Promoted=True.
\* Each call may time out: the journal then holds it Uncertain until a
\* repeated Promote succeeds ([af] §4.19).
CanPromote == tgtRole = "Active" /\ ~promoted /\ tgtEndpoint /\ PromoteGateOK

PromoteNet ==
    /\ CanPromote
    /\ tgtNet' = TRUE
    /\ UNCHANGED <<central, srcObj, srcRt, tgtRole, tgtDel, tgtEndpoint, mtr, promoted, tgtVol, tgtVM, dest, other>>

PromoteVol ==
    /\ CanPromote /\ tgtNet
    /\ tgtVol' = TRUE
    /\ UNCHANGED <<central, srcObj, srcRt, tgtRole, tgtDel, tgtEndpoint, mtr, promoted, tgtNet, tgtVM, dest, other>>

\* MachineRuntime.Promote needs receive-finished (FAILED_PRECONDITION otherwise).
PromoteMachine ==
    /\ CanPromote /\ tgtNet /\ tgtVol /\ tgtVM \in {"received", "running"}
    /\ tgtVM' = "active"
    /\ UNCHANGED <<central, srcObj, srcRt, tgtRole, tgtDel, tgtEndpoint, mtr, promoted, tgtNet, tgtVol, dest, other>>

SetPromoted ==
    /\ CanPromote /\ tgtNet /\ tgtVol /\ tgtVM = "active"
    /\ promoted' = TRUE /\ promUnres' = FALSE        \* the repeat resolved it
    /\ UNCHANGED <<central, srcObj, srcRt, tgtRole, tgtDel, tgtEndpoint, mtr, tgtNet, tgtVol, tgtVM, elig, qForeign, other>>

\* A Promote call that gets no answer (deadline, UNAVAILABLE, a restart).
PromoteUncertain ==
    /\ budget > 0 /\ CanPromote /\ ~promUnres
    /\ promUnres' = TRUE /\ budget' = budget - 1
    /\ \/ UNCHANGED <<tgtNet, tgtVol, tgtVM>>
       \/ ~tgtNet /\ tgtNet' = TRUE /\ UNCHANGED <<tgtVol, tgtVM>>
    /\ UNCHANGED <<central, srcObj, srcRt, tgtRole, tgtDel, tgtEndpoint, mtr, promoted, elig, qForeign, srcLost, recVM, manual>>

\* The target copy deleted by a rollback: DeleteMachine.
DeleteTargetMachine ==
    /\ tgtDel /\ tgtVM # "dead" /\ tgtVM # "none"
    /\ tgtVM' = "dead"
    /\ UNCHANGED <<central, srcObj, srcRt, tgtRole, tgtDel, tgtEndpoint, mtr, promoted, tgtNet, tgtVol, dest, other>>

\* The scheduler re-quarantines on the inventory's report event ([af] §4.6,
\* §4.17): an unresolved operation or a foreign machine.
Requarantine ==
    /\ elig # "invquar" /\ (Unresolved \/ qForeign)
    /\ elig' = "invquar"
    /\ UNCHANGED <<central, srcObj, srcRt, tgtObj, qForeign, promUnres, other>>

\* Quarantine clear: no foreign machine and no unresolved operation.
ClearQuarantine ==
    /\ elig = "invquar" /\ ~Unresolved /\ ~qForeign
    /\ elig' = "ok"
    /\ UNCHANGED <<central, srcObj, srcRt, tgtObj, qForeign, promUnres, other>>

\* Environment: a foreign machine appears in the destination's inventory, or
\* its capacity shrinks below allocated (Overcommitted).
ForeignAppears ==
    /\ budget > 0 /\ ~qForeign
    /\ qForeign' = TRUE /\ budget' = budget - 1
    /\ UNCHANGED <<central, srcObj, srcRt, tgtObj, elig, promUnres, srcLost, recVM, manual>>

Overcommit ==
    /\ budget > 0 /\ elig = "ok"
    /\ elig' = "overcommit" /\ budget' = budget - 1
    /\ UNCHANGED <<central, srcObj, srcRt, tgtObj, qForeign, promUnres, srcLost, recVM, manual>>

\* The operator removes the foreign machine.
OperatorRemovesForeign ==
    /\ qForeign
    /\ qForeign' = FALSE
    /\ UNCHANGED <<central, srcObj, srcRt, tgtObj, elig, promUnres, other>>

\* The operator resolves the uncertain Promote by hand (`journal resolve`).
OperatorResolvesJournal ==
    /\ OperatorJournalResolve /\ promUnres
    /\ promUnres' = FALSE
    /\ UNCHANGED <<central, srcObj, srcRt, tgtObj, elig, qForeign, other>>

-----------------------------------------------------------------------------
Faulty ==
    \/ MigrateTimeout \/ LoseComplete \/ LoseOk \/ PromoteUncertain
    \/ ForeignAppears \/ Overcommit \/ LoseSourceHost
    \/ StartRollback       \* time-outs and cancellation can always start one

CentralSteps ==
    \/ HandOff \/ DeliverHandOff \/ SwitchOver \/ Advance \/ RoleActive \/ PruneSource
    \/ EndSucceeded \/ WithdrawPlain \/ DeleteTarget \/ EndRolledBack \/ WithdrawNamed
    \/ OutcomeNone \/ FenceBeforeEnd \/ EndByRecovery
    \/ RecoveryFence \/ RecoveryAdvance \/ RecoveryBoot \/ OperatorRecover

CauseRollback == StartRollback /\ (Trigger \/ TargetRefused \/ (handedOff /\ srcRep \in {"Failed", "Cancelled"}))

Hosts_ ==
    \/ CallMigrate \/ ProviderMigrate \/ ReportSource \/ CancelMigration \/ Forward
    \/ SendFails \/ CompleteArrives \/ OkArrives \/ RollForward \/ DeleteSourceMachine
    \/ Prepare \/ ReportTargetReady \/ PromoteNet \/ PromoteVol \/ PromoteMachine
    \/ SetPromoted \/ DeleteTargetMachine \/ Requarantine \/ ClearQuarantine
    \/ OperatorRemovesForeign \/ OperatorResolvesJournal

Next == Faulty \/ CentralSteps \/ Hosts_

\* LoseComplete when the target is gone is not a fault: it must happen.
CompleteDropped == LoseComplete /\ tgtVM # "awaiting"

Fairness ==
    /\ WF_vars(CauseRollback)
    /\ WF_vars(CompleteDropped)
    /\ WF_vars(HandOff) /\ WF_vars(DeliverHandOff) /\ WF_vars(SwitchOver) /\ WF_vars(Advance)
    /\ WF_vars(RoleActive) /\ WF_vars(PruneSource) /\ WF_vars(EndSucceeded)
    /\ WF_vars(WithdrawPlain) /\ WF_vars(DeleteTarget) /\ WF_vars(EndRolledBack)
    /\ WF_vars(WithdrawNamed) /\ WF_vars(OutcomeNone) /\ WF_vars(FenceBeforeEnd)
    /\ WF_vars(EndByRecovery) /\ WF_vars(RecoveryFence) /\ WF_vars(RecoveryAdvance)
    /\ WF_vars(RecoveryBoot) /\ WF_vars(OperatorRecover)
    /\ WF_vars(CallMigrate) /\ WF_vars(ProviderMigrate) /\ WF_vars(ReportSource)
    /\ WF_vars(CancelMigration) /\ WF_vars(Forward) /\ WF_vars(CompleteArrives)
    /\ WF_vars(OkArrives) /\ WF_vars(RollForward) /\ WF_vars(DeleteSourceMachine)
    /\ WF_vars(Prepare) /\ WF_vars(ReportTargetReady) /\ WF_vars(PromoteNet)
    /\ WF_vars(PromoteVol) /\ WF_vars(PromoteMachine) /\ WF_vars(SetPromoted)
    /\ WF_vars(DeleteTargetMachine) /\ WF_vars(Requarantine) /\ WF_vars(ClearQuarantine)
    /\ WF_vars(OperatorRemovesForeign) /\ WF_vars(OperatorResolvesJournal)

Spec == Init /\ [][Next]_vars
FairSpec == Spec /\ Fairness

-----------------------------------------------------------------------------
(* Safety.                                                                  *)
SrcExec == srcVM = "run"
TgtExec == tgtVM \in {"running", "active"}
RecExec == recVM = "running"
Count(b) == IF b THEN 1 ELSE 0

\* At most one runtime copy executes (unfrozen and running).
AtMostOneExecuting == Count(SrcExec) + Count(TgtExec) + Count(RecExec) <= 1

\* With recovery a lost source host may still run its VM: the Fence cuts its
\* I/O. At most one copy executes with its I/O unfenced.
AtMostOneUnfencedExecuting ==
    Count(SrcExec /\ ~fence) + Count(TgtExec /\ ~(fence /\ epoch # 2)) + Count(RecExec) <= 1

\* After the point of no return the source is never resumed.
SourceNeverResumedAfterPNR == PNR => srcVM # "run"

EpochMonotone == [][epoch' >= epoch]_vars

\* The destination owns the Machine iff the epoch advanced to it.
DestOwnsIffAdvanced ==
    /\ (tgtRole = "Active" \/ promoted \/ tgtVM = "active") => epoch = 2
    /\ epoch = 2 => (~tgtDel /\ srcMig = "acked" /\ srcVM # "run")

\* An attempt that rolled back without a Fence leaves the source holding
\* the Machine: no transfer to the target ever happened.
RolledBackMeansNoTransfer ==
    (ph = "Ended" /\ result = "RolledBack" /\ ~Trigger) => srcMig \notin {"fwd", "acked"}

\* [af] §4.8: "an unresolved inventory must not let a promotion activate I/O
\* next to an unexplained machine": the target never executes on a
\* destination under an inventory quarantine.
NoExecutionUnderInventoryQuarantine == TgtExec => elig # "invquar"

\* The action form: the target starts executing only with the gate's
\* permission (no inventory quarantine at that moment).
StartsExecutingOnlyWithPermission == [][~TgtExec /\ TgtExec' => elig # "invquar"]_vars

-----------------------------------------------------------------------------
(* Liveness.                                                                *)
\* The migration completes or rolls back.
CompletesOrRollsBack == <>(ph = "Ended")
\* A committed destination eventually executes (promoted) once its
\* quarantine clears; with fair operators removing foreign machines.
CommittedDestinationExecutes == (epoch = 2) ~> promoted
\* A rollback without a Fence leaves the source running.
RollbackLeavesSourceRunning ==
    (ph = "Ended" /\ result = "RolledBack" /\ ~fence /\ ~srcLost) ~> (srcVM = "run")

=============================================================================
