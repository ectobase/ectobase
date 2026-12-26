----------------------------- MODULE Migration -----------------------------
(***************************************************************************)
(* Live migration of a Machine from epoch 1 (the source copy) to a target  *)
(* copy, with up to two attempts (A: target epoch 2, B: target epoch 3)    *)
(* and recovery (epoch 4). It follows the code's ordering:                 *)
(*  - "central" is the cell, which moves a VM between its own hosts:       *)
(*    internal/celllifecycle/live.go (live, tell, arrive, back), and       *)
(*    internal/controllers/lifecycle/migration.go (RollbackCause,          *)
(*    HandOffOutcome);                                                     *)
(*  - computelet: pkg/computelet/migration.go (prepare, migrateSource,     *)
(*    answerWithdrawn, promote);                                           *)
(*  - Cloud Hypervisor: pkg/migration/relay.go (freeze before Complete,    *)
(*    complete-forwarded, complete-acked, delivered + thaw),               *)
(*    pkg/runtime/migrate_source.go (Migrate, CancelMigration,             *)
(*    sendOutcome), migrate_target.go (receive, Promote), rollforward.go;  *)
(* plus the allocation design's additions ([af] §4.8 T1, plan B B7.4b.13): *)
(* the destination's eligibility, MigrationTargetReady, TargetRefused, the *)
(* Promote gate, and the journal's unanswered Promote ([af] §4.19).        *)
(*                                                                         *)
(* Three approved fixes are switches (README, findings M1-M3):             *)
(*  FixM1  an unanswered Promote after a durable epoch commit is           *)
(*         CompletionPending: it does not quarantine the host by itself;   *)
(*  FixM2  the target receives paused (CompletePaused); the runtime's      *)
(*         Promote resumes it; Promote is issued (gate checked) and        *)
(*         applied (runtime) in separate steps;                           *)
(*  FixM3  attempts are bound to (Machine UID, source epoch, endpoint);    *)
(*         the provider keeps durable per-attempt states with tombstones;  *)
(*         cancel serializes against start and is persisted before it is   *)
(*         acknowledged; central rolls back only on a durable cancel or a  *)
(*         definitive pre-transfer failure.                                *)
(* AuthorityEnvelope models Stage 4's runtime authority envelope: the      *)
(* runtime re-checks the permission at the resume itself.                  *)
(*                                                                         *)
(* FixM2 is the rewrite mode the user chose: the CH relay rewrites         *)
(* Complete into CompletePaused, the source exits after the target's       *)
(* acknowledgement, and the target provider keeps a durable promotion      *)
(* state per received copy: ReceivedPaused -> PromotionPending (persisted  *)
(* before the resume) -> Promoted (after the resume was observed). A       *)
(* Promote that finds no VMM answers "lost", never success.                *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets, TLC

CONSTANTS
    Attempts,          \* {"A"} or {"A", "B"}
    Faults,            \* budget of fault actions
    FaultKinds,        \* enabled faults: subset of FaultSet below
    FixM1, FixM2, FixM3,
    AuthorityEnvelope,
    Mutation           \* "none", or one safety check dropped (README, mutations)

FaultSet == {"timeout", "dupSend", "lossComplete", "lossOk", "lossCancelResp",
             "lossPromoteResp", "restart", "targetLost", "replaceDest", "foreign",
             "overcommit", "recovery", "vmmDeath", "tgtRestart"}
MutationSet == {"none", "powerOnBypasses", "restartResumes", "absentIsSuccess",
                "resumeNotIdempotent", "relayFallback", "gateIgnoresQuarantine",
                "cancelNotPersisted", "noTombstone"}
ASSUME Attempts \in {{"A"}, {"A", "B"}} /\ FaultKinds \subseteq FaultSet
ASSUME Mutation \in MutationSet

None == "none"
TgtEpoch(x) == IF x = "A" THEN 2 ELSE 3
RecEpoch == 4
NextAtt(x) == IF x = "A" /\ "B" \in Attempts THEN "B" ELSE None
Definitive == {"Cancelled", "Failed", "Succeeded"}
Phases == {"Running", "CancelRequested", "Cancelled", "Failed", "Succeeded"}

VARIABLES
    \* central: Machine.status
    cur,        \* the current attempt
    ph,         \* "Preparing" | "Migrating" | "RollingBack" | "SwitchingOver" | "Ended"
    result,     \* per attempt: "none" | "Succeeded" | "RolledBack" | "RolledBackRecovery"
    handedOff,  \* status.migration.handedOff of the current attempt
    epoch,      \* Machine.status.epoch
    fence,      \* the recovery Fence: cuts the I/O of every epoch below RecEpoch
    \* the source instance and its computelet
    srcSpec,    \* spec.migration: [att, st], st \in {"none", "handed", "withdrawn"}
    srcRep,     \* status.migration: [att, ph]
    srcWait,    \* the computelet waits on a provider call
    sent,       \* per attempt: Migrate calls sent
    \* the network between the source computelet and its provider
    toProv,     \* requests: [op, att, n]
    toCl,       \* responses: [op, att, res]
    \* the source provider (CH) and its relay
    pst,        \* per attempt: "Unknown" | Phases (durable)
    relay,      \* per attempt: "none" | "sending" | "fwd" | "acked" | "ended"
    pabort,     \* per attempt: an acknowledged, unpersisted cancel (pre-fix only)
    plast,      \* the attempt of the provider's single migration record (pre-fix)
    fwdEver,    \* per attempt: Complete was forwarded (history)
    cmpl, okm,  \* per attempt: Complete and the target's OK: "none" | "flight" | "dlv" | "lost"
    srcVM,      \* "run" | "frozen" | "done" | "dead"
    \* the target copies
    tgt,        \* per attempt: [role, del, ep, mtr, nv, vm, prom, lost, inc, died, xlost]
                \*   died: its VMM died (a fault); xlost: the computelet reported
                \*   the execution state lost
    tps,        \* per attempt, FixM2: the target provider's durable promotion state:
                \*   "none" | "ReceivedPaused" | "PromotionPending" | "Promoted"
    rs,         \* per attempt: a runtime Promote resumed the guest (history)
    pr,         \* per attempt: the runtime Promote: "idle" | "req" (issued) |
                \*   "resuming" (PromotionPending persisted) | "resp" (answered)
    pres,       \* per attempt: the applied Promote's answer: "none" | "ok" | "refused" |
                \*   "lost" (no VMM) | "error"
    pj,         \* per attempt: the journal holds the machine Promote open
    pw,         \* per attempt: the computelet waits on its Promote call
    \* the destination host
    elig,       \* "ok" | "overcommit"
    quar,       \* its current record has an inventory quarantine
    qForeign,   \* its inventory reports a foreign machine (or restore is pending)
    dInc,       \* its current incarnation (Host UID)
    \* recovery and the rest
    srcPruned, srcLost, manual, recVM,
    ev,         \* scenario events that happened (history)
    budget

vars == <<cur, ph, result, handedOff, epoch, fence, srcSpec, srcRep, srcWait, sent,
          toProv, toCl, pst, relay, pabort, plast, fwdEver, cmpl, okm, srcVM,
          tgt, tps, rs, pr, pres, pj, pw, elig, quar, qForeign, dInc,
          srcPruned, srcLost, manual, recVM, ev, budget>>

cen == <<cur, ph, result, handedOff, epoch, fence>>
scl == <<srcSpec, srcRep, srcWait, sent>>
net == <<toProv, toCl>>
prv == <<pst, relay, pabort, plast, fwdEver, cmpl, okm, srcVM>>
pmv == <<tps, rs, pr, pres, pj, pw>>
dst == <<elig, quar, qForeign, dInc>>
oth == <<srcPruned, srcLost, manual, recVM, ev, budget>>

NoTgt == [role |-> "Target", del |-> FALSE, ep |-> FALSE, mtr |-> "unset", nv |-> FALSE,
          vm |-> "none", prom |-> FALSE, lost |-> FALSE, inc |-> 0,
          died |-> FALSE, xlost |-> FALSE]

Init ==
    /\ cur = "A" /\ ph = "Preparing" /\ result = [x \in Attempts |-> "none"]
    /\ handedOff = FALSE /\ epoch = 1 /\ fence = FALSE
    /\ srcSpec = [att |-> None, st |-> "none"] /\ srcRep = [att |-> None, ph |-> "none"]
    /\ srcWait = FALSE /\ sent = [x \in Attempts |-> 0]
    /\ toProv = {} /\ toCl = {}
    /\ pst = [x \in Attempts |-> "Unknown"] /\ relay = [x \in Attempts |-> "none"]
    /\ pabort = [x \in Attempts |-> FALSE] /\ plast = None
    /\ fwdEver = [x \in Attempts |-> FALSE]
    /\ cmpl = [x \in Attempts |-> "none"] /\ okm = [x \in Attempts |-> "none"]
    /\ srcVM = "run"
    /\ tgt = [x \in Attempts |-> NoTgt]
    /\ tps = [x \in Attempts |-> "none"] /\ rs = [x \in Attempts |-> FALSE]
    /\ pr = [x \in Attempts |-> "idle"] /\ pres = [x \in Attempts |-> "none"]
    /\ pj = [x \in Attempts |-> FALSE] /\ pw = [x \in Attempts |-> FALSE]
    /\ elig = "ok" /\ quar = FALSE /\ qForeign = FALSE /\ dInc = 1
    /\ srcPruned = FALSE /\ srcLost = FALSE /\ manual = FALSE /\ recVM = "none"
    /\ ev = {} /\ budget = Faults

Fault(k) == k \in FaultKinds /\ budget > 0 /\ budget' = budget - 1

-----------------------------------------------------------------------------
(* Central's lifecycle controller.                                          *)
Active == ph \in {"Preparing", "Migrating", "RollingBack", "SwitchingOver"}
\* The source epoch's recovery trigger: its host is lost, or the operator's
\* recover annotation.
SrcTrigger == epoch = 1 /\ (srcLost \/ manual)
\* A committed target epoch whose copy's host incarnation was replaced, or
\* whose host is lost: hostwatch requests recovery ([af] §4.21).
\* A reported loss of the execution state (FixM2: the VMM died) is one too.
TgtTrigger == \E x \in Attempts : epoch = TgtEpoch(x) /\ (tgt[x].inc # dInc \/ tgt[x].lost \/ tgt[x].xlost)
Trigger == SrcTrigger \/ TgtTrigger

SourceSucceeded == handedOff /\ srcRep = [att |-> cur, ph |-> "Succeeded"]
SourceNone == srcRep.att = cur /\ srcRep.ph \in {"Cancelled", "Failed"}

\* A rollback cause the controller sees. Time-outs and the trigger's
\* removal can also start one at any moment (StartRollback below).
RealCause ==
    \/ SrcTrigger
    \/ tgt[cur].mtr = "False"            \* TargetRefused (B7.4b.13 step 3c)
    \/ tgt[cur].lost \/ tgt[cur].xlost   \* TargetLost
    \/ tgt[cur].inc \notin {0, dInc}      \* TargetLost: HostLost for a replaced incarnation (§4.21)
    \/ handedOff /\ SourceNone

HandOff ==
    /\ ph = "Preparing" /\ tgt[cur].ep /\ tgt[cur].mtr = "True" /\ ~SrcTrigger
    /\ ph' = "Migrating" /\ handedOff' = TRUE
    /\ UNCHANGED <<cur, result, epoch, fence, scl, net, prv, tgt, pmv, dst, oth>>

DeliverHandOff ==
    /\ ph = "Migrating" /\ handedOff /\ srcSpec.st = "none" /\ ~srcPruned
    /\ srcSpec' = [att |-> cur, st |-> "handed"]
    /\ UNCHANGED <<cen, srcRep, srcWait, sent, net, prv, tgt, pmv, dst, oth>>

StartRollback ==
    /\ ph \in {"Preparing", "Migrating"} /\ ~SourceSucceeded
    /\ ph' = "RollingBack"
    /\ UNCHANGED <<cur, result, handedOff, epoch, fence, scl, net, prv, tgt, pmv, dst, oth>>
CauseRollback == StartRollback /\ RealCause

SwitchOver ==
    /\ ph \in {"Migrating", "RollingBack"} /\ SourceSucceeded
    /\ ph = "RollingBack" => ~fence
    /\ ph' = "SwitchingOver"
    /\ UNCHANGED <<cur, result, handedOff, epoch, fence, scl, net, prv, tgt, pmv, dst, oth>>

Advance ==
    /\ ph = "SwitchingOver" /\ epoch = 1
    /\ epoch' = TgtEpoch(cur)
    /\ UNCHANGED <<cur, ph, result, handedOff, fence, scl, net, prv, tgt, pmv, dst, oth>>

RoleExecution(x) ==
    /\ epoch = TgtEpoch(x) /\ tgt[x].role = "Target"
    /\ tgt' = [tgt EXCEPT ![x].role = "Execution"]
    /\ UNCHANGED <<cen, scl, net, prv, pmv, dst, oth>>

PruneSource ==
    /\ epoch > 1 /\ ~srcPruned
    /\ srcPruned' = TRUE
    /\ UNCHANGED <<cen, scl, net, prv, tgt, pmv, dst, srcLost, manual, recVM, ev, budget>>

\* switchedOver: ends once the target runs, or at once should the new epoch
\* need recovery.
EndSucceeded ==
    /\ ph = "SwitchingOver" /\ epoch = TgtEpoch(cur) /\ (tgt[cur].prom \/ TgtTrigger)
    /\ ph' = "Ended" /\ result' = [result EXCEPT ![cur] = "Succeeded"]
    /\ UNCHANGED <<cur, handedOff, epoch, fence, scl, net, prv, tgt, pmv, dst, oth>>

\* finishRollback without a hand-off.
WithdrawPlain ==
    /\ ph = "RollingBack" /\ ~handedOff /\ srcSpec.st # "none" /\ ~srcPruned
    /\ srcSpec' = [att |-> None, st |-> "none"]
    /\ UNCHANGED <<cen, srcRep, srcWait, sent, net, prv, tgt, pmv, dst, oth>>

DeleteTarget ==
    /\ ph = "RollingBack" /\ ~handedOff /\ ~tgt[cur].del /\ ~SrcTrigger
    /\ tgt' = [tgt EXCEPT ![cur].del = TRUE]
    /\ UNCHANGED <<cen, scl, net, prv, pmv, dst, oth>>

\* epochLeft; a lost target's copies keep their finalizer and are not waited
\* for (releaseLostTarget); a copy recorded with a replaced incarnation is
\* force-released (F-release), its VM left to the new incarnation's inventory.
EndRolledBack ==
    /\ ph = "RollingBack" /\ ~handedOff
    /\ srcSpec.st = "none" \/ srcPruned
    /\ \/ SrcTrigger
       \/ /\ tgt[cur].del
          /\ \/ tgt[cur].vm \in {"none", "dead"} \/ tgt[cur].lost
             \/ tgt[cur].inc \notin {0, dInc}
    /\ ph' = "Ended"
    /\ result' = [result EXCEPT ![cur] = IF SrcTrigger THEN "RolledBackRecovery" ELSE "RolledBack"]
    /\ UNCHANGED <<cur, handedOff, epoch, fence, scl, net, prv, tgt, pmv, dst, oth>>

\* awaitOutcome: withdraw naming the endpoint; HandOffOutcome decides.
WithdrawNamed ==
    /\ ph = "RollingBack" /\ handedOff /\ srcSpec # [att |-> cur, st |-> "withdrawn"] /\ ~srcPruned
    /\ srcSpec' = [att |-> cur, st |-> "withdrawn"]
    /\ UNCHANGED <<cen, srcRep, srcWait, sent, net, prv, tgt, pmv, dst, oth>>

OutcomeNone ==
    /\ ph = "RollingBack" /\ handedOff /\ srcSpec = [att |-> cur, st |-> "withdrawn"]
    /\ SourceNone
    /\ handedOff' = FALSE
    /\ UNCHANGED <<cur, ph, result, epoch, fence, scl, net, prv, tgt, pmv, dst, oth>>

FenceBeforeEnd ==
    /\ ph = "RollingBack" /\ SrcTrigger /\ ~fence
    /\ fence' = TRUE
    /\ UNCHANGED <<cur, ph, result, handedOff, epoch, scl, net, prv, tgt, pmv, dst, oth>>

EndByRecovery ==
    /\ ph = "RollingBack" /\ SrcTrigger /\ (handedOff => fence)
    /\ ph' = "Ended" /\ result' = [result EXCEPT ![cur] = "RolledBackRecovery"]
    /\ UNCHANGED <<cur, handedOff, epoch, fence, scl, net, prv, tgt, pmv, dst, oth>>

\* The next attempt after a rollback, while the trigger persists.
Retry ==
    /\ ph = "Ended" /\ result[cur] = "RolledBack" /\ NextAtt(cur) # None
    /\ ~Trigger /\ epoch = 1 /\ srcSpec.st = "none"
    /\ cur' = NextAtt(cur) /\ ph' = "Preparing" /\ handedOff' = FALSE
    /\ UNCHANGED <<result, epoch, fence, scl, net, prv, tgt, pmv, dst, oth>>

\* Recovery: the Fence is created and enforced, the epoch advances past every
\* attempt's, a new copy boots elsewhere.
RecoveryFence ==
    /\ Trigger /\ ~Active /\ ~fence
    /\ fence' = TRUE
    /\ UNCHANGED <<cur, ph, result, handedOff, epoch, scl, net, prv, tgt, pmv, dst, oth>>

RecoveryAdvance ==
    /\ Trigger /\ ~Active /\ fence
    /\ epoch' = RecEpoch
    /\ UNCHANGED <<cur, ph, result, handedOff, fence, scl, net, prv, tgt, pmv, dst, oth>>

RecoveryBoot ==
    /\ epoch = RecEpoch /\ recVM = "none"
    /\ recVM' = "running"
    /\ UNCHANGED <<cen, scl, net, prv, tgt, pmv, dst, srcPruned, srcLost, manual, ev, budget>>

LoseSourceHost ==
    /\ "recovery" \in FaultKinds /\ Fault("recovery") /\ ~srcLost /\ epoch = 1
    /\ srcLost' = TRUE
    /\ UNCHANGED <<cen, scl, net, prv, tgt, pmv, dst, srcPruned, manual, recVM, ev>>

\* The operator's recover annotation for a stranded Complete that never
\* reached the target (docs/operations.md), or whose target's VMM died
\* after the receive while the source never learnt of it (the OK lost).
OperatorRecover ==
    /\ ("recovery" \in FaultKinds \/ "vmmDeath" \in FaultKinds) /\ ~manual /\ epoch = 1
    /\ \E x \in Attempts : relay[x] = "fwd" /\ (cmpl[x] = "lost" \/ tgt[x].died)
                           /\ tgt[x].vm \notin {"paused", "running"}
    /\ manual' = TRUE
    /\ UNCHANGED <<cen, scl, net, prv, tgt, pmv, dst, srcPruned, srcLost, recVM, ev, budget>>

-----------------------------------------------------------------------------
(* The source computelet (migrateSource, answerWithdrawn).                  *)
SrcUp == ~srcLost /\ ~srcPruned

\* What GetMachine shows for attempt x. Before FixM3 the provider keeps one
\* migration record, of the last endpoint it was asked about.
Seen(x) == IF FixM3 \/ plast = x THEN pst[x] ELSE "Unknown"
DefRep(x) == srcRep.att = x /\ srcRep.ph \in Definitive

Send(m) == toProv' = toProv \cup {m}

SrcCallMigrate ==
    LET x == srcSpec.att IN
    /\ SrcUp /\ ~srcWait /\ srcSpec.st = "handed"
    /\ Seen(x) = "Unknown" /\ ~DefRep(x)
    /\ sent[x] < (IF "dupSend" \in FaultKinds THEN 2 ELSE 1)
    /\ Send([op |-> "migrate", att |-> x, n |-> sent[x] + 1])
    /\ sent' = [sent EXCEPT ![x] = @ + 1]
    /\ srcWait' = TRUE
    /\ UNCHANGED <<cen, srcSpec, srcRep, toCl, prv, tgt, pmv, dst, oth>>

\* A withdrawn endpoint. Fixed: CancelMigration naming the attempt; its
\* durable answer is reported. Pre-fix: GetMachine decides; with no
\* migration to the endpoint, the report is Cancelled (NotStartedMessage).
SrcWithdraw ==
    LET x == srcSpec.att IN
    /\ SrcUp /\ ~srcWait /\ srcSpec.st = "withdrawn" /\ ~DefRep(x)
    /\ IF FixM3
       THEN /\ srcRep # [att |-> x, ph |-> "CancelRequested"]
            /\ Send([op |-> "cancel", att |-> x, n |-> 0])
            /\ srcWait' = TRUE
            /\ UNCHANGED srcRep
       ELSE IF Seen(x) = "Running"
       THEN /\ Send([op |-> "cancel", att |-> x, n |-> 0])
            /\ srcWait' = TRUE
            /\ UNCHANGED srcRep
       ELSE /\ Seen(x) = "Unknown"
            /\ srcRep' = [att |-> x, ph |-> "Cancelled"]
            /\ UNCHANGED <<toProv, srcWait>>
    /\ UNCHANGED <<cen, srcSpec, sent, toCl, prv, tgt, pmv, dst, oth>>

\* The report from GetMachine; a definitive report is kept.
SrcReport ==
    LET x == srcSpec.att IN
    /\ SrcUp /\ x # None /\ ~DefRep(x)
    /\ Seen(x) \in Phases /\ srcRep # [att |-> x, ph |-> Seen(x)]
    /\ srcRep' = [att |-> x, ph |-> Seen(x)]
    /\ UNCHANGED <<cen, srcSpec, srcWait, sent, net, prv, tgt, pmv, dst, oth>>

SrcRecv(m) ==
    /\ m \in toCl /\ SrcUp
    /\ toCl' = toCl \ {m}
    /\ srcWait' = FALSE
    /\ srcRep' = IF m.att = srcSpec.att /\ m.res \in Phases /\ ~DefRep(m.att)
                 THEN [att |-> m.att, ph |-> m.res] ELSE srcRep
    /\ UNCHANGED <<cen, srcSpec, sent, toProv, prv, tgt, pmv, dst, oth>>

\* The call's deadline passes once no answer can come any more ...
SrcTimeout ==
    /\ srcWait /\ toCl = {} /\ toProv = {}
    /\ srcWait' = FALSE
    /\ UNCHANGED <<cen, srcSpec, srcRep, sent, net, prv, tgt, pmv, dst, oth>>
\* ... or early, while the request is still on its way (a fault).
SrcTimeoutEarly ==
    /\ Fault("timeout") /\ srcWait /\ toProv # {}
    /\ srcWait' = FALSE
    /\ UNCHANGED <<cen, srcSpec, srcRep, sent, net, prv, tgt, pmv, dst, srcPruned, srcLost, manual, recVM, ev>>

LoseResp(m) ==
    /\ m \in toCl
    /\ \/ /\ Fault("lossCancelResp") /\ m.op = "cancel" /\ m.res \in {"Cancelled", "CancelRequested"}
          /\ ev' = ev \cup {"cancelRespLost"}
       \/ /\ Fault("timeout") /\ m.op = "migrate"
          /\ UNCHANGED ev
    /\ toCl' = toCl \ {m}
    /\ UNCHANGED <<cen, scl, toProv, prv, tgt, pmv, dst, srcPruned, srcLost, manual, recVM>>

-----------------------------------------------------------------------------
(* The source provider (CH) and its relay.                                  *)
Respond(op, x, res) == toCl' = toCl \cup {[op |-> op, att |-> x, res |-> res]}
Busy(x) == \E y \in Attempts \ {x} : pst[y] \in {"Running", "CancelRequested"}
\* The receiver listens: a deleted copy on a lost host still does.
CanStart(x) == srcVM = "run" /\ tgt[x].vm = "awaiting"

ProvMigrate(m) ==
    LET x == m.att IN
    /\ m \in toProv /\ m.op = "migrate" /\ ~srcLost
    /\ toProv' = toProv \ {m}
    /\ ev' = IF x # cur /\ result[x] # "none" THEN ev \cup {"lateOldReq"} ELSE ev
    /\ IF FixM3
       THEN CASE pst[x] # "Unknown" ->                    \* a tombstone, or known: no start
                   /\ Respond("migrate", x, pst[x])
                   /\ UNCHANGED <<pst, relay, pabort, plast>>
              [] Busy(x) ->
                   /\ Respond("migrate", x, "Conflict")
                   /\ UNCHANGED <<pst, relay, pabort, plast>>
              [] CanStart(x) ->
                   /\ pst' = [pst EXCEPT ![x] = "Running"] /\ relay' = [relay EXCEPT ![x] = "sending"]
                   /\ Respond("migrate", x, "Running")
                   /\ UNCHANGED <<pabort, plast>>
              [] OTHER ->                                \* definitive pre-transfer failure
                   /\ pst' = [pst EXCEPT ![x] = "Failed"]
                   /\ Respond("migrate", x, "Failed")
                   /\ UNCHANGED <<relay, pabort, plast>>
       ELSE CASE pst[x] \in {"Running", "Succeeded"} ->   \* the same endpoint: as it is
                   /\ Respond("migrate", x, pst[x])
                   /\ UNCHANGED <<pst, relay, pabort, plast>>
              [] \E y \in Attempts \ {x} : pst[y] = "Running" ->
                   /\ Respond("migrate", x, "Conflict")
                   /\ UNCHANGED <<pst, relay, pabort, plast>>
              [] CanStart(x) ->                          \* a terminal phase allows a new Migrate
                   /\ pst' = [pst EXCEPT ![x] = "Running"] /\ relay' = [relay EXCEPT ![x] = "sending"]
                   /\ pabort' = [pabort EXCEPT ![x] = FALSE] /\ plast' = x
                   /\ Respond("migrate", x, "Running")
              [] OTHER ->
                   /\ pst' = [pst EXCEPT ![x] = "Failed"] /\ plast' = x
                   /\ Respond("migrate", x, "Failed")
                   /\ UNCHANGED <<relay, pabort>>
    /\ UNCHANGED <<cen, scl, fwdEver, cmpl, okm, srcVM, tgt, pmv, dst, srcPruned, srcLost, manual, recVM, budget>>

ProvCancel(m) ==
    LET x == m.att
        y == plast IN
    /\ m \in toProv /\ m.op = "cancel" /\ ~srcLost
    /\ toProv' = toProv \ {m}
    /\ IF FixM3
       THEN \* Under the machine's lock, serialized with start and Forward;
            \* persisted, then answered.
            /\ CASE pst[x] = "Unknown" ->
                      /\ pst' = IF Mutation = "noTombstone" THEN pst
                                ELSE [pst EXCEPT ![x] = "Cancelled"]
                      /\ UNCHANGED relay
                      /\ Respond("cancel", x, "Cancelled")
                 [] pst[x] = "Running" /\ relay[x] = "sending" ->
                      /\ pst' = [pst EXCEPT ![x] = "Cancelled"] /\ relay' = [relay EXCEPT ![x] = "ended"]
                      /\ Respond("cancel", x, "Cancelled")
                 [] pst[x] = "Running" ->
                      /\ pst' = [pst EXCEPT ![x] = "CancelRequested"] /\ UNCHANGED relay
                      /\ Respond("cancel", x, "CancelRequested")
                 [] OTHER ->
                      /\ UNCHANGED <<pst, relay>>
                      /\ Respond("cancel", x, pst[x])
            /\ ev' = IF pst[x] \in {"Unknown", "Running"} THEN ev \cup {"cancelDone"} ELSE ev
            /\ UNCHANGED <<pabort, plast>>
       ELSE \* CancelMigration{ref}: whatever migration the machine runs.
            /\ CASE y # None /\ pst[y] = "Running" /\ relay[y] = "sending" ->
                      /\ pabort' = [pabort EXCEPT ![y] = TRUE]
                      /\ Respond("cancel", y, "Cancelled")
                      /\ ev' = ev \cup {"cancelDone"}
                 [] y # None ->
                      /\ Respond("cancel", y, pst[y]) /\ UNCHANGED <<pabort, ev>>
                 [] OTHER ->
                      /\ Respond("cancel", x, "Unknown") /\ UNCHANGED <<pabort, ev>>
            /\ UNCHANGED <<pst, relay, plast>>
    /\ UNCHANGED <<cen, scl, fwdEver, cmpl, okm, srcVM, tgt, pmv, dst, srcPruned, srcLost, manual, recVM, budget>>

\* Pre-fix: the acknowledged cancel reaches the VMM and is recorded later.
ProvAbort(x) ==
    /\ pabort[x] /\ relay[x] = "sending"
    /\ relay' = [relay EXCEPT ![x] = "ended"] /\ pst' = [pst EXCEPT ![x] = "Cancelled"]
    /\ pabort' = [pabort EXCEPT ![x] = FALSE]
    /\ UNCHANGED <<cen, scl, net, plast, fwdEver, cmpl, okm, srcVM, tgt, pmv, dst, oth>>

\* The provider process restarts: what was not persisted is lost. The relay
\* units and the network go on. Mutation cancelNotPersisted: a tombstone was
\* acknowledged before it was written, and the restart loses it.
ProvRestart ==
    /\ Fault("restart")
    /\ pabort' = [x \in Attempts |-> FALSE]
    /\ pst' = IF Mutation = "cancelNotPersisted"
              THEN [x \in Attempts |-> IF pst[x] = "Cancelled" /\ relay[x] = "none"
                                       THEN "Unknown" ELSE pst[x]]
              ELSE pst
    /\ ev' = IF "cancelDone" \in ev THEN ev \cup {"restartAfterCancel"} ELSE ev
    /\ UNCHANGED <<cen, scl, net, relay, plast, fwdEver, cmpl, okm, srcVM, tgt, pmv, dst,
                   srcPruned, srcLost, manual, recVM>>

\* The relay freezes the source VMM, records complete-forwarded, sends
\* Complete. Fixed: under the same lock as cancel (pst = Running).
Forward(x) ==
    /\ relay[x] = "sending" /\ srcVM = "run" /\ pst[x] = "Running"
    /\ srcVM' = "frozen" /\ relay' = [relay EXCEPT ![x] = "fwd"]
    /\ cmpl' = [cmpl EXCEPT ![x] = "flight"] /\ fwdEver' = [fwdEver EXCEPT ![x] = TRUE]
    /\ UNCHANGED <<cen, scl, net, pst, pabort, plast, okm, tgt, pmv, dst, oth>>

\* The send fails before Complete: the relay ends, the source runs on.
SendFails(x) ==
    /\ relay[x] = "sending"
    /\ relay' = [relay EXCEPT ![x] = "ended"] /\ pst' = [pst EXCEPT ![x] = "Failed"]
    /\ UNCHANGED <<cen, scl, net, pabort, plast, fwdEver, cmpl, okm, srcVM, tgt, pmv, dst, oth>>

\* Complete reaches the target: CH resumes the guest there (receive-finished).
\* FixM2 (rewrite mode): the relay sent CompletePaused; the target provider
\* persists ReceivedPaused, then acknowledges; the guest stays paused.
\* Mutation relayFallback: the relay silently forwards a plain Complete.
Paused == FixM2 /\ Mutation # "relayFallback"
CompleteArrives(x) ==
    /\ cmpl[x] = "flight" /\ tgt[x].vm = "awaiting"
    /\ cmpl' = [cmpl EXCEPT ![x] = "dlv"] /\ okm' = [okm EXCEPT ![x] = "flight"]
    /\ tgt' = [tgt EXCEPT ![x].vm = IF Paused THEN "paused" ELSE "running"]
    /\ tps' = IF FixM2 THEN [tps EXCEPT ![x] = "ReceivedPaused"] ELSE tps
    /\ UNCHANGED <<cen, scl, net, pst, relay, pabort, plast, fwdEver, srcVM, rs, pr, pres, pj, pw, dst, oth>>

\* Complete is lost: a fault while the receiver waits, a certainty once it is gone.
LoseComplete(x) ==
    /\ cmpl[x] = "flight"
    /\ IF tgt[x].vm = "awaiting" THEN Fault("lossComplete") ELSE UNCHANGED budget
    /\ cmpl' = [cmpl EXCEPT ![x] = "lost"]
    /\ UNCHANGED <<cen, scl, net, pst, relay, pabort, plast, fwdEver, okm, srcVM, tgt, pmv, dst,
                   srcPruned, srcLost, manual, recVM, ev>>
CompleteDropped(x) == LoseComplete(x) /\ tgt[x].vm # "awaiting"

\* The OK comes back: complete-acked, delivered, the VMM thawed to finish.
OkArrives(x) ==
    /\ okm[x] = "flight"
    /\ okm' = [okm EXCEPT ![x] = "dlv"] /\ relay' = [relay EXCEPT ![x] = "acked"]
    /\ pst' = [pst EXCEPT ![x] = "Succeeded"]
    /\ srcVM' = IF srcVM = "frozen" THEN "done" ELSE srcVM
    /\ UNCHANGED <<cen, scl, net, pabort, plast, fwdEver, cmpl, tgt, pmv, dst, oth>>

LoseOk(x) ==
    /\ Fault("lossOk") /\ okm[x] = "flight"
    /\ okm' = [okm EXCEPT ![x] = "lost"]
    /\ UNCHANGED <<cen, scl, net, pst, relay, pabort, plast, fwdEver, cmpl, srcVM, tgt, pmv, dst,
                   srcPruned, srcLost, manual, recVM, ev>>

\* The operator's roll-forward: only with receive-finished on the target.
RollForward(x) ==
    /\ relay[x] = "fwd" /\ tgt[x].vm \in {"paused", "running"} /\ okm[x] # "flight"
    /\ relay' = [relay EXCEPT ![x] = "acked"] /\ pst' = [pst EXCEPT ![x] = "Succeeded"]
    /\ srcVM' = IF srcVM = "frozen" THEN "done" ELSE srcVM
    /\ UNCHANGED <<cen, scl, net, pabort, plast, fwdEver, cmpl, okm, tgt, pmv, dst, oth>>

DeleteSourceMachine ==
    /\ srcPruned /\ srcVM # "dead" /\ ~srcLost
    /\ srcVM' = "dead"
    /\ UNCHANGED <<cen, scl, net, pst, relay, pabort, plast, fwdEver, cmpl, okm, tgt, pmv, dst, oth>>

-----------------------------------------------------------------------------
(* The target computelet, its runtime, and the destination.                 *)
\* The permission to execute ([af] §4.8): role Execution (central committed
\* the epoch), the copy's recorded incarnation is the Host's current one,
\* no inventory quarantine (or restore), the assignment not superseded.
Permitted(x) ==
    /\ tgt[x].role = "Execution" /\ ~tgt[x].del /\ ~tgt[x].lost
    /\ epoch = TgtEpoch(x) /\ tgt[x].inc = dInc
    /\ ~quar /\ ~fence

\* reconcileTarget: CreateMachine (target mode), PrepareMigration once, gated.
Prepare(x) ==
    /\ x = cur /\ ph = "Preparing" /\ ~tgt[x].del /\ ~tgt[x].ep /\ ~tgt[x].lost
    /\ elig = "ok" /\ ~quar
    /\ tgt' = [tgt EXCEPT ![x].vm = "awaiting", ![x].ep = TRUE, ![x].inc = dInc]
    /\ UNCHANGED <<cen, scl, net, prv, pmv, dst, oth>>

ReportTargetReady(x) ==
    /\ x = cur /\ tgt[x].role = "Target" /\ ~tgt[x].del /\ ~tgt[x].lost /\ epoch = 1
    /\ tgt[x].inc \in {0, dInc}
    /\ LET v == IF elig = "ok" /\ ~quar THEN "True" ELSE "False" IN
          /\ (v = "True" => tgt[x].ep)
          /\ tgt[x].mtr # v /\ tgt' = [tgt EXCEPT ![x].mtr = v]
    /\ UNCHANGED <<cen, scl, net, prv, pmv, dst, oth>>

\* promote: the network and volume Promotes (one step), then the machine's.
PromoteNV(x) ==
    /\ Permitted(x) /\ ~tgt[x].prom /\ ~tgt[x].nv
    /\ tgt' = [tgt EXCEPT ![x].nv = TRUE]
    /\ UNCHANGED <<cen, scl, net, prv, pmv, dst, oth>>

\* The computelet's gate as implemented (mutation gateIgnoresQuarantine: an
\* open completion lets the gate skip the quarantine, which M1 forbids).
Gate(x) ==
    IF Mutation = "gateIgnoresQuarantine" /\ pj[x]
    THEN Permitted(x) \/ (quar /\ ~fence /\ tgt[x].role = "Execution" /\ ~tgt[x].del
                          /\ ~tgt[x].lost /\ epoch = TgtEpoch(x) /\ tgt[x].inc = dInc)
    ELSE Permitted(x)

\* IssuePromote: the gate passes, the journal intent is written, the call sent.
IssuePromote(x) ==
    /\ Gate(x) /\ ~tgt[x].prom /\ tgt[x].nv /\ ~tgt[x].xlost
    /\ pr[x] = "idle" /\ ~pw[x]
    /\ pr' = [pr EXCEPT ![x] = "req"] /\ pj' = [pj EXCEPT ![x] = TRUE] /\ pw' = [pw EXCEPT ![x] = TRUE]
    /\ UNCHANGED <<cen, scl, net, prv, tgt, tps, rs, pres, dst, oth>>

Answer(x, a) == pr' = [pr EXCEPT ![x] = "resp"] /\ pres' = [pres EXCEPT ![x] = a]
NoVMM(x) == tgt[x].vm \in {"none", "dead"}

\* ApplyPromote: the runtime acts on a Promote. With the authority envelope
\* it first re-checks the permission.
\* Before FixM2 (CH today): it flips the record to ACTIVE; with no runtime
\* record (the VMM is gone) it still answers success.
\* FixM2: the durable promotion state decides. No VMM: "lost", never success
\* (mutation absentIsSuccess). Promoted: success, no second resume.
\* PromotionPending with the guest running (a restart or a lost answer
\* after the resume): observe it, persist Promoted, success; CH's vm.resume
\* on a running VM fails, so calling it again (mutation resumeNotIdempotent)
\* answers an error. Otherwise: persist PromotionPending, then resume.
ApplyPromote(x) ==
    /\ pr[x] = "req"
    /\ IF AuthorityEnvelope /\ ~Permitted(x)
       THEN Answer(x, "refused") /\ UNCHANGED <<tgt, tps, rs>>
       ELSE IF ~FixM2
       THEN CASE NoVMM(x) ->
                   Answer(x, "ok") /\ UNCHANGED <<tgt, tps, rs>>
              [] tgt[x].vm \in {"paused", "running"} ->
                   /\ Answer(x, "ok") /\ tgt' = [tgt EXCEPT ![x].vm = "running"]
                   /\ rs' = [rs EXCEPT ![x] = TRUE] /\ UNCHANGED tps
              [] OTHER ->                                   \* not received yet
                   Answer(x, "refused") /\ UNCHANGED <<tgt, tps, rs>>
       ELSE CASE NoVMM(x) ->
                   Answer(x, IF Mutation = "absentIsSuccess" THEN "ok" ELSE "lost")
                   /\ UNCHANGED <<tgt, tps, rs>>
              [] tps[x] = "none" ->                         \* not received yet
                   Answer(x, "refused") /\ UNCHANGED <<tgt, tps, rs>>
              [] tps[x] = "Promoted" ->
                   Answer(x, "ok") /\ UNCHANGED <<tgt, tps, rs>>
              [] tps[x] = "PromotionPending" /\ tgt[x].vm = "running" ->
                   IF Mutation = "resumeNotIdempotent"
                   THEN Answer(x, "error") /\ UNCHANGED <<tgt, tps, rs>>
                   ELSE /\ Answer(x, "ok") /\ tps' = [tps EXCEPT ![x] = "Promoted"]
                        /\ UNCHANGED <<tgt, rs>>
              [] OTHER ->
                   /\ tps' = [tps EXCEPT ![x] = "PromotionPending"]
                   /\ pr' = [pr EXCEPT ![x] = "resuming"]
                   /\ UNCHANGED <<tgt, rs, pres>>
    /\ UNCHANGED <<cen, scl, net, prv, pj, pw, dst, oth>>

\* FixM2: vm.resume, after PromotionPending was persisted. The authority
\* envelope is checked at the resume itself (the model's atomic step stands
\* for "the runtime's authority is revoked before the restriction applies").
Resume(x) ==
    /\ pr[x] = "resuming" /\ tgt[x].vm = "paused"
    /\ IF AuthorityEnvelope /\ ~Permitted(x)
       THEN Answer(x, "refused") /\ UNCHANGED <<tgt, rs>>
       ELSE /\ tgt' = [tgt EXCEPT ![x].vm = "running"] /\ rs' = [rs EXCEPT ![x] = TRUE]
            /\ UNCHANGED <<pr, pres>>
    /\ UNCHANGED <<cen, scl, net, prv, tps, pj, pw, dst, oth>>

\* FixM2: the resume is observed: Promoted is persisted and answered; a VMM
\* that died meanwhile is answered "lost".
Observe(x) ==
    /\ pr[x] = "resuming" /\ tgt[x].vm # "paused"
    /\ IF tgt[x].vm = "running"
       THEN Answer(x, "ok") /\ tps' = [tps EXCEPT ![x] = "Promoted"]
       ELSE Answer(x, "lost") /\ UNCHANGED tps
    /\ UNCHANGED <<cen, scl, net, prv, tgt, rs, pj, pw, dst, oth>>

\* The answer: OK closes the journal entry and sets Promoted; "lost" closes it
\* as a definite failure and reports the execution state lost; an error or a
\* refusal keeps it open (resolved by repeating it).
PromoteResp(x) ==
    /\ pr[x] = "resp" /\ pw[x]
    /\ pr' = [pr EXCEPT ![x] = "idle"] /\ pw' = [pw EXCEPT ![x] = FALSE]
    /\ CASE pres[x] = "ok" ->
              pj' = [pj EXCEPT ![x] = FALSE] /\ tgt' = [tgt EXCEPT ![x].prom = TRUE]
         [] pres[x] = "lost" ->
              pj' = [pj EXCEPT ![x] = FALSE] /\ tgt' = [tgt EXCEPT ![x].xlost = TRUE]
         [] OTHER -> UNCHANGED <<pj, tgt>>
    /\ UNCHANGED <<cen, scl, net, prv, tps, rs, pres, dst, oth>>

\* An answer after the caller gave up goes nowhere (the gRPC call is over).
PromoteRespLate(x) ==
    /\ pr[x] = "resp" /\ ~pw[x]
    /\ pr' = [pr EXCEPT ![x] = "idle"]
    /\ UNCHANGED <<cen, scl, net, prv, tgt, tps, rs, pres, pj, pw, dst, oth>>

\* The answer is lost: the runtime acted, the journal keeps the entry open.
LosePromoteResp(x) ==
    /\ Fault("lossPromoteResp") /\ pr[x] = "resp"
    /\ pr' = [pr EXCEPT ![x] = "idle"]
    /\ ev' = IF pres[x] = "ok" THEN ev \cup {"resumeRespLost"} ELSE ev
    /\ UNCHANGED <<cen, scl, net, prv, tgt, tps, rs, pres, pj, pw, dst, srcPruned, srcLost, manual, recVM>>

\* The call's deadline: once no answer can come, or early (a fault).
PromoteTimeout(x) ==
    /\ pw[x] /\ pr[x] = "idle"
    /\ pw' = [pw EXCEPT ![x] = FALSE]
    /\ UNCHANGED <<cen, scl, net, prv, tgt, tps, rs, pr, pres, pj, dst, oth>>
PromoteTimeoutEarly(x) ==
    /\ Fault("timeout") /\ pw[x] /\ pr[x] \in {"req", "resuming"}
    /\ pw' = [pw EXCEPT ![x] = FALSE]
    /\ UNCHANGED <<cen, scl, net, prv, tgt, tps, rs, pr, pres, pj, dst, srcPruned, srcLost, manual, recVM, ev>>

\* The released or superseded copy: DeleteMachine (its own session only).
DeleteTargetMachine(x) ==
    /\ tgt[x].del \/ epoch = RecEpoch \/ (result[x] # "none" /\ result[x] # "Succeeded")
    /\ tgt[x].vm \notin {"none", "dead"} /\ ~tgt[x].lost /\ tgt[x].inc = dInc
    /\ tgt' = [tgt EXCEPT ![x].vm = "dead"]
    /\ UNCHANGED <<cen, scl, net, prv, pmv, dst, oth>>

\* The destination VMM dies after it received the guest, at one of three
\* points ([af] decision "paused receive mode"): after the paused receive,
\* before central's commit (death1); after the commit, before the runtime
\* resumed it (death2); after the resume, before the Promote's answer reached
\* the journal (death3). The RAM state is gone; the provider daemon lives.
DeathPoint(x) ==
    IF epoch = 1 THEN "death1"
    ELSE IF epoch = TgtEpoch(x) /\ ~rs[x] THEN "death2"
    ELSE IF epoch = TgtEpoch(x) /\ rs[x] /\ ~tgt[x].prom THEN "death3"
    ELSE None
VmmDies(x) ==
    /\ Fault("vmmDeath") /\ tgt[x].vm \in {"paused", "running"} /\ ~tgt[x].del
    /\ DeathPoint(x) # None
    /\ tgt' = [tgt EXCEPT ![x].vm = "dead", ![x].died = TRUE]
    /\ ev' = ev \cup {DeathPoint(x)}
    /\ UNCHANGED <<cen, scl, net, prv, pmv, dst, srcPruned, srcLost, manual, recVM>>

\* FixM2: the runtime reports a received copy without a VMM as an execution
\* state loss (GetMachine, the inventory), never as running or stopped; the
\* computelet reports it, and hostwatch requests recovery like a lost host.
\* Before the fix nothing is assumed to report it (the decision: "do not
\* assume the existing termination reconciler reaches it").
ReportLoss(x) ==
    /\ FixM2 /\ tgt[x].died /\ ~tgt[x].xlost /\ ~tgt[x].del /\ tgt[x].inc = dInc
    /\ tgt' = [tgt EXCEPT ![x].xlost = TRUE]
    /\ UNCHANGED <<cen, scl, net, prv, pmv, dst, oth>>

\* FixM2: an open Promote of a copy whose VMM is gone is closed as a definite
\* failure (no effect can follow: no VMM, durable state not Promoted).
CloseLost(x) ==
    /\ FixM2 /\ pj[x] /\ ~pw[x] /\ pr[x] = "idle" /\ tgt[x].died
    /\ pj' = [pj EXCEPT ![x] = FALSE]
    /\ UNCHANGED <<cen, scl, net, prv, tgt, tps, rs, pr, pres, pw, dst, oth>>

\* The target provider daemon restarts; the VMM lives (the CH spike). An
\* in-flight Promote is dropped (its caller times out); the durable promotion
\* state survives. Mutation restartResumes: the restarted provider derives
\* "running" from receive-finished and resumes a received copy.
TgtProvRestart ==
    /\ Fault("tgtRestart")
    /\ pr' = [x \in Attempts |-> IF pr[x] \in {"req", "resuming"} THEN "idle" ELSE pr[x]]
    /\ tgt' = IF Mutation = "restartResumes"
              THEN [x \in Attempts |-> IF tgt[x].vm = "paused"
                                       THEN [tgt[x] EXCEPT !.vm = "running"] ELSE tgt[x]]
              ELSE tgt
    /\ UNCHANGED <<cen, scl, net, prv, tps, rs, pres, pj, pw, dst, srcPruned, srcLost, manual, recVM, ev>>

\* An ordinary power-on (StartMachine) of a received, unpromoted copy. The
\* fixed ERI tells a received copy from a stopped one, and refuses it (a
\* no-op, not modelled). Mutation powerOnBypasses: it resumes the guest.
PowerOn(x) ==
    /\ Mutation = "powerOnBypasses" /\ tgt[x].vm = "paused"
    /\ tgt' = [tgt EXCEPT ![x].vm = "running"]
    /\ UNCHANGED <<cen, scl, net, prv, pmv, dst, oth>>

TargetLost(x) ==
    /\ Fault("targetLost") /\ x = cur /\ ~tgt[x].lost
    /\ tgt' = [tgt EXCEPT ![x].lost = TRUE]
    /\ UNCHANGED <<cen, scl, net, prv, pmv, dst, srcPruned, srcLost, manual, recVM, ev>>

\* The destination Host is deleted and recreated: a new incarnation, whose
\* record starts quarantined (InventoryPending).
ReplaceDest ==
    /\ Fault("replaceDest") /\ dInc = 1
    /\ dInc' = 2 /\ quar' = TRUE
    /\ ev' = IF \E x \in Attempts : pr[x] # "idle" \/ pj[x] THEN ev \cup {"uidReplacedPending"} ELSE ev
    /\ UNCHANGED <<cen, scl, net, prv, tgt, pmv, elig, qForeign, srcPruned, srcLost, manual, recVM>>

\* What the inventory reports as unresolved: an open Promote whose call has
\* ended. With FixM1 an open Promote of a committed, current, unsuperseded
\* assignment is CompletionPending instead, and quarantines nothing.
CompletionPending(x) ==
    epoch = TgtEpoch(x) /\ tgt[x].inc = dInc /\ ~tgt[x].del /\ ~tgt[x].lost
Unresolved == \E x \in Attempts : pj[x] /\ ~pw[x] /\ ~(FixM1 /\ CompletionPending(x))

\* The scheduler's quarantine set (on the report event) and clear.
Requarantine ==
    /\ ~quar /\ (Unresolved \/ qForeign)
    /\ quar' = TRUE
    /\ ev' = IF \E x \in Attempts : pr[x] \in {"req", "resuming"} THEN ev \cup {"quarInWindow"} ELSE ev
    /\ UNCHANGED <<cen, scl, net, prv, tgt, pmv, elig, qForeign, dInc, srcPruned, srcLost, manual, recVM, budget>>

ClearQuarantine ==
    /\ quar /\ ~Unresolved /\ ~qForeign
    /\ quar' = FALSE
    /\ UNCHANGED <<cen, scl, net, prv, tgt, pmv, elig, qForeign, dInc, oth>>

ForeignAppears ==
    /\ Fault("foreign") /\ ~qForeign
    /\ qForeign' = TRUE
    /\ UNCHANGED <<cen, scl, net, prv, tgt, pmv, elig, quar, dInc, srcPruned, srcLost, manual, recVM, ev>>

Overcommit ==
    /\ Fault("overcommit") /\ elig = "ok"
    /\ elig' = "overcommit"
    /\ UNCHANGED <<cen, scl, net, prv, tgt, pmv, quar, qForeign, dInc, srcPruned, srcLost, manual, recVM, ev>>

OperatorRemovesForeign ==
    /\ qForeign
    /\ qForeign' = FALSE
    /\ UNCHANGED <<cen, scl, net, prv, tgt, pmv, elig, quar, dInc, oth>>

\* The operator resolves a superseded entry by hand (`journal resolve`): one
\* that is not CompletionPending (another incarnation, superseded epoch).
OperatorResolvesJournal(x) ==
    /\ pj[x] /\ ~pw[x] /\ pr[x] = "idle" /\ ~CompletionPending(x)
    /\ pj' = [pj EXCEPT ![x] = FALSE]
    /\ UNCHANGED <<cen, scl, net, prv, tgt, tps, rs, pr, pres, pw, dst, oth>>

-----------------------------------------------------------------------------
Faulty ==
    \/ StartRollback \/ SrcTimeoutEarly \/ ProvRestart \/ ReplaceDest
    \/ ForeignAppears \/ Overcommit \/ LoseSourceHost
    \/ \E m \in toCl : LoseResp(m)
    \/ \E x \in Attempts : LoseComplete(x) \/ LoseOk(x) \/ LosePromoteResp(x)
                           \/ PromoteTimeoutEarly(x) \/ TargetLost(x) \/ VmmDies(x)
    \/ TgtProvRestart

CentralSteps ==
    \/ HandOff \/ DeliverHandOff \/ SwitchOver \/ Advance \/ PruneSource
    \/ EndSucceeded \/ WithdrawPlain \/ DeleteTarget \/ EndRolledBack \/ WithdrawNamed
    \/ OutcomeNone \/ FenceBeforeEnd \/ EndByRecovery \/ Retry
    \/ RecoveryFence \/ RecoveryAdvance \/ RecoveryBoot \/ OperatorRecover
    \/ \E x \in Attempts : RoleExecution(x)

HostSteps ==
    \/ SrcCallMigrate \/ SrcWithdraw \/ SrcReport \/ SrcTimeout
    \/ \E m \in toCl : SrcRecv(m)
    \/ \E m \in toProv : ProvMigrate(m) \/ ProvCancel(m)
    \/ DeleteSourceMachine \/ Requarantine \/ ClearQuarantine \/ OperatorRemovesForeign
    \/ \E x \in Attempts :
         \/ ProvAbort(x) \/ Forward(x) \/ SendFails(x) \/ CompleteArrives(x) \/ OkArrives(x)
         \/ RollForward(x) \/ Prepare(x) \/ ReportTargetReady(x) \/ PromoteNV(x)
         \/ IssuePromote(x) \/ ApplyPromote(x) \/ PromoteResp(x) \/ PromoteRespLate(x) \/ PromoteTimeout(x)
         \/ DeleteTargetMachine(x) \/ OperatorResolvesJournal(x)
         \/ Resume(x) \/ Observe(x) \/ ReportLoss(x) \/ CloseLost(x) \/ PowerOn(x)

Next == Faulty \/ CentralSteps \/ HostSteps

\* SendFails is an outcome, not a duty: no fairness (a send may always succeed).
Fairness ==
    /\ WF_vars(CauseRollback)
    /\ WF_vars(HandOff) /\ WF_vars(DeliverHandOff) /\ WF_vars(SwitchOver) /\ WF_vars(Advance)
    /\ WF_vars(PruneSource) /\ WF_vars(EndSucceeded) /\ WF_vars(WithdrawPlain)
    /\ WF_vars(DeleteTarget) /\ WF_vars(EndRolledBack) /\ WF_vars(WithdrawNamed)
    /\ WF_vars(OutcomeNone) /\ WF_vars(FenceBeforeEnd) /\ WF_vars(EndByRecovery)
    /\ WF_vars(Retry) /\ WF_vars(RecoveryFence) /\ WF_vars(RecoveryAdvance)
    /\ WF_vars(RecoveryBoot) /\ WF_vars(OperatorRecover)
    /\ WF_vars(SrcCallMigrate) /\ WF_vars(SrcWithdraw) /\ WF_vars(SrcReport) /\ WF_vars(SrcTimeout)
    /\ WF_vars(\E m \in toCl : SrcRecv(m))
    /\ WF_vars(\E m \in toProv : ProvMigrate(m) \/ ProvCancel(m))
    /\ WF_vars(DeleteSourceMachine) /\ WF_vars(Requarantine) /\ WF_vars(ClearQuarantine)
    /\ WF_vars(OperatorRemovesForeign)
    /\ \A x \in Attempts :
         /\ WF_vars(RoleExecution(x)) /\ WF_vars(ProvAbort(x)) /\ WF_vars(Forward(x))
         /\ WF_vars(CompleteArrives(x)) /\ WF_vars(CompleteDropped(x)) /\ WF_vars(OkArrives(x))
         /\ WF_vars(RollForward(x)) /\ WF_vars(Prepare(x)) /\ WF_vars(ReportTargetReady(x))
         /\ WF_vars(PromoteNV(x)) /\ WF_vars(IssuePromote(x)) /\ WF_vars(ApplyPromote(x))
         /\ WF_vars(PromoteResp(x)) /\ WF_vars(PromoteRespLate(x)) /\ WF_vars(PromoteTimeout(x))
         /\ WF_vars(DeleteTargetMachine(x)) /\ WF_vars(OperatorResolvesJournal(x))
         /\ WF_vars(Resume(x)) /\ WF_vars(Observe(x)) /\ WF_vars(ReportLoss(x)) /\ WF_vars(CloseLost(x))

Spec == Init /\ [][Next]_vars
FairSpec == Spec /\ Fairness

-----------------------------------------------------------------------------
(* Safety.                                                                  *)
SrcExec == srcVM = "run"
TgtExec(x) == tgt[x].vm = "running"
RecExec == recVM = "running"
Count(b) == IF b THEN 1 ELSE 0
NTgtExec(f) == Cardinality({x \in Attempts : TgtExec(x) /\ f})

\* Without recovery: at most one runtime copy executes (unfrozen, running).
AtMostOneExecuting == Count(SrcExec) + NTgtExec(TRUE) + Count(RecExec) <= 1

\* With recovery a lost source host, or a kept target, may still run the
\* guest; the Fence cuts its I/O. This is "at most one copy executes with
\* unfenced I/O", not "at most one physical guest".
AtMostOneUnfencedExecuting ==
    Count(SrcExec /\ ~fence) + NTgtExec(~fence) + Count(RecExec) <= 1

\* After the point of no return (Complete forwarded, or central committed a
\* target epoch) the source is never resumed.
PNR == (\E x \in Attempts : fwdEver[x] \/ epoch = TgtEpoch(x))
SourceNeverResumedAfterPNR == PNR => srcVM # "run"

EpochMonotone == [][epoch' >= epoch]_vars

\* The destination owns the Machine iff the epoch advanced to it.
DestOwnsIffAdvanced ==
    \A x \in Attempts :
       /\ (tgt[x].role = "Execution" \/ tgt[x].prom) => epoch >= TgtEpoch(x)
       /\ epoch = TgtEpoch(x) => (~tgt[x].del /\ pst[x] = "Succeeded" /\ srcVM # "run")

\* An attempt rolled back (not by recovery) never sent Complete.
NoTransferAfterRollback == \A x \in Attempts : result[x] = "RolledBack" => ~fwdEver[x]

\* G1: the target starts executing only when an issued Promote is applied:
\* the gate passed at issue time.
StartsOnlyViaIssuedPromote ==
    [][\A x \in Attempts : ~TgtExec(x) /\ TgtExec(x)' => pr[x] \in {"req", "resuming"}]_vars

\* G2: the target starts executing only while it is permitted to, at the
\* moment the runtime resumes it (the authority envelope's guarantee).
StartsOnlyWithCurrentPermission ==
    [][\A x \in Attempts : ~TgtExec(x) /\ TgtExec(x)' => Permitted(x)]_vars

\* G3: a Promote is issued only for a committed, current, unquarantined
\* assignment (holds by construction; checked to keep it so).
IssuesOnlyWithPermission ==
    [][\A x \in Attempts : pr[x] = "idle" /\ pr'[x] = "req" => Permitted(x)]_vars

\* "VMM absent" is never reported as success: Promoted only after a runtime
\* Promote resumed the guest.
PromotedOnlyIfResumed == \A x \in Attempts : tgt[x].prom => rs[x]

\* Scenario-gated forms: the counterexample must contain the scenario.
ScnCancelRespLost == "cancelRespLost" \in ev => NoTransferAfterRollback
ScnRestartAfterCancel == "restartAfterCancel" \in ev => NoTransferAfterRollback
ScnLateOldRequest == "lateOldReq" \in ev => NoTransferAfterRollback
\* A Promote issued before the quarantine, applied after it.
ScnPromoteWindow ==
    [][("quarInWindow" \in ev) => \A x \in Attempts : ~TgtExec(x) /\ TgtExec(x)' => Permitted(x)]_vars
\* The Host UID replaced while a promotion is pending.
ScnUidReplaced ==
    [][("uidReplacedPending" \in ev) => \A x \in Attempts : ~TgtExec(x) /\ TgtExec(x)' => Permitted(x)]_vars

-----------------------------------------------------------------------------
(* Liveness.                                                                *)
Finished == ph = "Ended" /\ (result[cur] # "RolledBack" \/ NextAtt(cur) = None \/ Trigger)
CompletesOrRollsBack == <>Finished

\* A committed destination eventually executes (Promoted) once its
\* quarantine clears, unless recovery supersedes it.
CommittedDestinationExecutes ==
    \A x \in Attempts : (epoch = TgtEpoch(x)) ~> (tgt[x].prom \/ epoch = RecEpoch)

\* The runtime resumed the guest but its answer and the journal's completion
\* were lost: promotion still completes.
ScnResumeRespLost ==
    ("resumeRespLost" \in ev) ~> (\A x \in Attempts : epoch = TgtEpoch(x) => tgt[x].prom)

\* The destination VMM dies (DeathPoint): the guest's RAM is gone, so the
\* Machine is recovered (from its disks, under the Fence); with death3 the
\* open Promote also completes without an operator. The safety invariants
\* (one unfenced copy, no resumed source) are checked alongside.
Recovered == epoch = RecEpoch /\ recVM = "running"
ScnDeathBeforeCommit == ("death1" \in ev) ~> Recovered
ScnDeathBeforePromote == ("death2" \in ev) ~> Recovered
ScnDeathAfterResume == ("death3" \in ev) ~> (Recovered /\ \A x \in Attempts : ~pj[x])

=============================================================================
