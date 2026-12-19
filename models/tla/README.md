# Protocol models (TLA+)

Two TLA+ models of the cell protocols in
`docs/specs/2026-12-19-ectobase-cell-allocation-fencing-design.md` (cited as
**[af]**), checked with TLC. They are the first step of the verification track
for B7.4b.10–.16. The randomized envtest simulator comes later and is not here.

| Model | Protocol | Source of truth |
|---|---|---|
| `Allocation.tla` | fencing tokens, `HostAllocation` reserve / bind / confirm / void / remove, capacity, Host incarnations, quarantine and inventory, the computelet's activation gate | [af] §3, §4.4–4.8, §4.14–4.19 |
| `Migration.tla` | live migration hand-off, the point of no return, switch-over, promotion, rollback, the destination's eligibility | [af] §4.8 (T1), plan B B7.4b.13, and the code (below) |

## Running

```
make models              # every configuration (about 18 minutes on 16 cores)
make models MODELS=quick # the short set (about 2 minutes)
```

`make models` runs `check.sh` inside `nix shell nixpkgs#tlaplus18` (TLC 2.18).
`check.sh` knows the expected outcome of each configuration: `pass`, or the
property a configuration exists to show failing (a finding below). It exits
non-zero when an outcome differs. One configuration by hand:

```
nix shell nixpkgs#tlaplus18 -c models/tla/run.sh MCMigration MCMigrationLive -difftrace
```

`MCAllocation.tla` and `MCMigration.tla` are the model-checking modules; each
`.cfg` is one configuration.

## Results

TLC 2.18, 16 workers. "Distinct" is the number of distinct states.

| Configuration | What it covers | Outcome | Distinct | Time |
|---|---|---|---|---|
| `MCAllocation` | 2 hosts × capacity 1, 2 copies, 2 scheduler processes, one leader change, one client time-out or broker spec change | pass | 3,391,478 | 34 s |
| `MCAllocationOneHost` | 1 host × capacity 1 contended by 2 copies, two leader changes, two faults | pass | 11,096,815 | 1 min 33 s |
| `MCAllocationIncarnation` | Host deleted and recreated, stalled requests, ERI time-outs, one leader change | pass | 33,090,780 | 4 min 08 s |
| `MCAllocationShrink` | capacity 2 → 1 under 2 copies, stalls, user deletes, one leader change | pass | 27,075,626 | 3 min 51 s |
| `MCAllocationBoot` | from no records: create quarantined, inventory, clear; user deletes | pass | 7,473,608 | 1 min 13 s |
| `MCAllocationRogue` | 1 host, a cell admin writing anything under the same admission | pass | 1,084,217 | 10 s |
| `MCAllocationIncSmall` | incarnations with one scheduler process (mutation runs) | pass | 393,783 | 4 s |
| `MCAllocationLive` | liveness (`EventuallySettled`, `OrphansReleased`): 1 host × capacity 2, 2 copies, one leader change, one fault | pass | 2,232,707 | 4 min 42 s |
| `MCAllocationLiveIncarnation` | the same liveness across a Host recreation (2 hosts, 1 scheduler) | pass | 435,495 | 1 min 21 s |
| `MCAllocationNoHoldAddedAfterRetirement` | [af] §4.5 F-add "stable" claim | fails (P1) | 3,672 | < 1 s |
| `MCAllocationNoEntryRemovedUnderHold` | [af] §4.8 "Stability" claim | fails (P1) | 20,280 | 1 s |
| `MCMigration` | safety with recovery, 3 faults | pass | 37,820 | < 1 s |
| `MCMigrationStrict` | strict "one executing copy", no recovery | pass | 11,862 | < 1 s |
| `MCMigrationLive` | liveness | fails (M1, M3) | 37,820 | 3 s |
| `MCMigrationQuar` | the Promote gate as an execution gate | fails (M2) | 3,154 (to the violation) | < 1 s |
| `MCMigrationRB` | a rolled-back attempt never transferred | fails (M3) | 6,235 (to the violation) | < 1 s |
| `MigrationFixed` | all properties, with the three proposed fixes | pass | 23,410 | 2 s |

### Model validation by mutation

Each row drops one check, as [af] §7 #10 does for the specs, and must make a
property fail. A mutation that still passes means the check is not
load-bearing for the modelled invariants (stated as a finding where it
matters).

| Mutation (`Mutation = …`) | [af] §7 #10 | Configuration | Result |
|---|---|---|---|
| `removeIgnoresRv`: Remove Reserved without the rv condition | (d) | `MCAllocationRogue` | `NoPrematureRelease` fails |
| `bindIgnoresEntry`: B-bind without the reservation | (b) | `MCAllocationRogue` | `NoPrematureRelease` fails |
| `reserveIgnoresCapacity` | (c) | `MCAllocationRogue` | `CapacityHolds` fails |
| `clearIgnoresUnresolved` | (p)-like | `MCAllocationIncSmall` | `StrictNoUnaccountedExecution` fails |
| `noQuiescence`: a session ends while its CreateMachine is in flight, unjournalled | ([af] §4.19) | `MCAllocationIncSmall` | `StrictNoUnaccountedExecution` fails |
| `createUnquarantined` | (o) | `MCAllocationIncSmall` | `StrictNoUnaccountedExecution` fails (passes on `MCAllocationBoot`: a new host has no foreign VM) |
| `bindIgnoresHostUID` | (f) | `MCAllocationIncSmall` | passes (note N2) |
| `fAddIgnoresUID` | (g), half | `MCAllocationIncSmall` | passes (note N2) |
| `clearIgnoresNonce` | (u) | `MCAllocationIncSmall` | passes (note N3) |

Without the rogue writer, `bindIgnoresEntry` and `reserveIgnoresCapacity` pass
too: an honest scheduler never sends such a write, and the record CAS stops
the races. Those checks are what make admission universal ([af] §4.18).

## Findings

### Design bugs

#### M1. An uncertain `Promote` deadlocks a committed migration (liveness)

[af] §4.19 makes an unanswered `Promote` `Uncertain` "until a repeated `Promote`
succeeds", and reports every unresolved `Uncertain` entry, so the scheduler
quarantines the destination `UnresolvedOperations` (an inventory quarantine,
§4.17). §4.8 then refuses every gated operation under an inventory quarantine,
"including those remaining `Promote` calls". The only thing that resolves the
entry is the call the gate forbids.

Trace (`MCMigrationLive`, `CommittedDestinationExecutes`):

1. `Prepare`, `ReportTargetReady` (True), `HandOff`, `DeliverHandOff`.
2. `CallMigrate`, the provider starts sending; the relay freezes the source and
   forwards Complete; `CompleteArrives` (the target runs the guest);
   `OkArrives` (source `done`); the source reports `Succeeded`.
3. `SwitchOver`, `Advance` (epoch 2), `RoleActive`, `PruneSource`,
   `DeleteSourceMachine`.
4. `PromoteUncertain`: a network `Promote` times out; the journal holds it
   Uncertain.
5. `Requarantine`: the next inventory reports it; the record turns
   `UnresolvedOperations`.
6. Stuttering: `CanPromote` is false under an inventory quarantine; the
   quarantine clear needs no unresolved operations. `Promoted=True` never
   comes, and the attempt never ends (`switchedOver` waits for `Reached`).

Only an operator's `journal resolve` breaks it, and that command needs the
computelet stopped. A transient plugin outage (`UNAVAILABLE` past the
deadline) is enough to trigger it.

**Proposed fix.** An unanswered `Promote` of a migration whose epoch central
has advanced is open completion, not an unresolved operation: the journal
keeps it open (it is still repeated and closed by a successful repeat), but the
inventory does not report it in `unresolvedOperations`, because it cannot
introduce an unaccounted machine (its machine and entry exist). Modelled as
`PromoteExemptFromUnresolved`; `MigrationFixed` passes.

#### M2. The `Promote` gate does not gate execution on Cloud Hypervisor

[af] §4.8 separates ownership from permission to execute: under an inventory
quarantine "the remaining `Promote` calls are not issued … An unresolved
inventory must not let a promotion activate I/O next to an unexplained
machine". The provider does not work that way. On receive-finished the target
VM is Created and runs the guest, with its memory and disks
(`pkg/runtime/migrate_target.go` `recordReceive`: "a received VM is Created and
runs"; `docs/operations.md`: "The target runs the guest, with its memory and
its disks"). `MachineRuntime.Promote` only flips the record to `ACTIVE`. The
guest runs on the destination from Complete on, whatever the gate says, and
before central has advanced the epoch.

Trace (`MCMigrationQuar`, `NoExecutionUnderInventoryQuarantine`):

1. `Prepare`, `ReportTargetReady` (True).
2. `ForeignAppears`, `Requarantine`: the destination turns `ForeignMachines`.
   `MigrationTargetReady` is still True: the target re-evaluates only at its
   next resync.
3. `HandOff` (central reads the stale True), `DeliverHandOff`, `CallMigrate`,
   provider starts, `Forward`.
4. `CompleteArrives`: the guest runs on a destination under an inventory
   quarantine.

Step 2's staleness is not needed: a quarantine that arrives after the
hand-off gives the same result, and [af] accepts rolling forward then.

**Proposed fix**, either:

- (a) make it true: the ERI requires a target to stay paused after receiving
  until `MachineRuntime.Promote`, and CH receives paused (its protocol already
  has `CompletePaused`; `relay.go` handles `cmdCompletePaused`) and resumes in
  `Promote`. This lengthens the downtime by the network and volume `Promote`
  calls. It depends on M1's fix: without it, M1 leaves the guest paused
  forever. Modelled as `FixPausedReceive`; `MigrationFixed` checks the action
  property `StartsExecutingOnlyWithPermission`.
- (b) or correct [af] §4.8: the destination's eligibility is enforced only
  before the hand-off (`PrepareMigration` and `MigrationTargetReady`); after
  it, the guest may run on an ineligible destination, and holding `Promote`
  back only keeps network routes and the volume holder in target mode.

#### M3. A late `Migrate` can transfer the guest after the rollback (existing code)

`answerWithdrawn` reports `Cancelled` with `NotStartedMessage` when the machine
shows no migration to the withdrawn endpoint, "after which no `Migrate` to it
is ever called". A `Migrate` already called, whose answer the computelet did
not get (deadline, `UNAVAILABLE`), is not covered: if the provider runs it after
that `GetMachine`, it starts a transfer central has already written off.

Trace (`MCMigrationRB`, `RolledBackMeansNoTransfer`):

1. `Prepare`, `ReportTargetReady`, `HandOff`, `DeliverHandOff`.
2. `StartRollback` (time-out or cancel).
3. `CallMigrate`; `MigrateTimeout`: the computelet gives up; the provider has
   not run the call yet.
4. `WithdrawNamed`; `ReportSource`: `GetMachine` shows no migration, so the
   report is `Cancelled` (NotStarted).
5. `OutcomeNone`, `WithdrawPlain`, `DeleteTarget`.
6. `ProviderMigrate`: the provider runs the old call; the target's receiver
   still exists, so the send starts.
7. `DeleteTargetMachine`, `EndRolledBack`: the attempt ends `RolledBack`.
8. `Forward`: the relay freezes the source and forwards Complete.

The source is now frozen for good (Complete may have left, so CH never thaws
it), the target is deleted, and central believes the source holds the
Machine. If Complete reaches the target before step 7, the target runs the
guest until `DeleteMachine` kills it. Either way the guest stops; two copies
never run at once (the safety invariants hold). `MCMigrationLive` also fails
`RollbackLeavesSourceRunning` this way.

How likely it is depends on the provider. CH's `Migrate` takes the machine's
lock and uses its context in `checkRunning` and `startRelay`, so a call that
reaches the handler after its deadline mostly fails. No contract says so.

**Proposed fix.** Before answering NotStarted, the computelet calls
`CancelMigration` naming the endpoint, and the ERI makes that a tombstone: a
later `Migrate` to a cancelled endpoint is refused. Alternatively, journal
`Migrate` as an intent (§4.19 does not list it) and answer NotStarted only when
no `Migrate` to the endpoint is open. Modelled as `FixTombstone`;
`MigrationFixed` passes.

### Precision of the design's statements (harmless, but stated wrongly)

#### P1. F-add can commit after the Host's UID changed; an entry can go while a hold is on

[af] §4.5 calls F-add "stable in the needed direction: once H's UID ≠ `u`, no
hold on a `u` copy can ever be added again", and §4.6 item 5 says "a retired
record therefore never gains a hold". F-add's admission reads the Host
(another key), so the check-to-commit gap applies.

Trace (`MCAllocationNoHoldAddedAfterRetirement`): the computelet sends F-add for
`b`, bound to `{h1, 1}`; admission passes (UID 1); `DeleteHost(h1)`; the F-add
commits. A hold now sits on a copy of a retired incarnation.

The same gap breaks §4.8 "Stability" ("While the finalizer is on the copy, the
entry cannot be removed"; `MCAllocationNoEntryRemovedUnderHold`): Remove Bound
(retired, no finalizer) is admitted, F-add commits on the instance key, the
removal commits on the record key.

It is harmless: the computelet re-reads its Host before every gated operation,
the gate compares the record's `hostUID`, and F-release removes the late hold.
The safety invariants hold in every configuration. Suggested wording: "no hold
on a `u` copy is added after H's UID ≠ `u` was observed by admission; a hold
whose admission preceded the change can still commit, and F-release removes
it".

### Notes (explicit assumptions and non-load-bearing checks)

- **N1. The source freezer is reliable.** "After the point of no return the
  source is never resumed" holds because nothing thaws a VMM after
  `complete-forwarded` except a delivered OK. An external thaw
  (`systemctl thaw`, a unit restart) breaks it; CH only detects it afterwards
  (`unanswered`: "both hosts may have run it"). The model assumes no external
  thaw.
- **N2. B-bind's Host-UID check and F-add's UID check are defense in depth.**
  Without either, every modelled invariant still holds: a bind can only name
  the record's own `hostUID` (it must match the entry's record), and the gate
  compares UIDs. The checks make refusals earlier (specs 11, 12d, 12a, 12b),
  not safety.
- **N3. The inventory nonce is not load-bearing in the model.** The model's
  inventory report is atomic (computed and written in one step), and a
  re-quarantine is triggered by the report that shows the problem, so a report
  older than the quarantine cannot also be clean. The nonce matters for what
  the model leaves out: a report computed, then delayed, then written.
- **N4. Quiescence is load-bearing.** If a session ends while a `CreateMachine`
  is in flight without journalling it, the new incarnation's record can clear
  and then a machine appears that nothing counts (mutation `noQuiescence`).
- **N5. `MigrationTargetReady` is read stale.** Central hands off on a True the
  target wrote before its destination turned ineligible (M2's trace). [af]
  accepts the consequence (roll forward), but "Central does not hand off while
  the condition is False" holds only for the condition as central sees it.
- **N6. A recovery's Fence does not stop execution.** With recovery, a lost
  source may still run, and a kept target may run the guest; the Fence cuts
  their I/O. The model checks "at most one copy executes with unfenced I/O"
  with recovery, and the strict "at most one executes" without it.

## What the models abstract away

**Allocation.tla**

- One resource (CPU), demand 1 per copy. No NICs (NIC grow, shrink, the
  Attach gate, foreign NIC usage), no sibling exclusion, no entry cap, no
  `restorePending`, no `lostQuarantineUntil`, no takeBack.
- Quarantine is one flag; its reasons are collapsed. Allocation quarantines
  (`MissingRecord`, `MissingReservation`, `EntryMismatch`) arise only out of
  band and are not modelled; the admin's Adopt is not modelled.
- Versions are per key (an etcd `mod_revision`); every scheduler write is a CAS
  carrying the client's resourceVersion, so admission and commit both compare
  it. F-add and F-release are not CAS: a changed key re-runs admission.
- Several cell-apiserver replicas are covered: each request is admitted and
  committed independently, in any interleaving, against one store.
- The election Lease is a term counter; expiry and clock skew are collapsed
  into "another tenure began". A deposed process keeps sending until it exits.
- The scheduler's cache is not modelled separately: every decision is taken
  from current state at send time, and requests are then delayed arbitrarily,
  which covers stale caches.
- The inventory report is atomic; sessions are per incarnation (no computelet
  crash within an incarnation); the journal holds only `CreateMachine`.
- The operator removes foreign machines and resolves uncertain creates
  (fairly, for liveness).

**Migration.tla**

- One attempt, live only; no retry after a rollback, no offline mode, no drain
  concurrency.
- Central reads the API's current state; staleness comes from the target's
  asynchronous `MigrationTargetReady` report.
- The destination's eligibility is one of `ok`, `overcommit`, `invquar`;
  `restorePending` behaves like `invquar`.
- Recovery is abstract: source host loss or the operator's recover annotation
  starts it; the Fence is created and enforced in one step; the next epoch
  boots elsewhere.
- Time-outs and cancellation can start a rollback at any moment.
- The relay's freeze, marker and Complete are one step; a failed freeze is
  `SendFails`.

**Neither model covers** the boundary and credentials (§4.20), the snapshot
sweep (§4.11), the restore procedure (§4.17), the journal's durability states,
or central's Reserve/Commit (Stage 3).

## Correspondence

### Allocation.tla

| Model action / definition | Design or code |
|---|---|
| `Elect`, `Exit`, `TokenValid` | [af] §3.1–3.5: tenure capture, process exit on tenure change, server-side validation |
| `Abandon` | client time-out; [af] §1 "a client timeout does not bound when the server commits" |
| `SchedSend` create | [af] §4.14 step 5, §4.17 (records created quarantined) |
| `SchedSend` capacity | [af] §4.15 capacity reconciler |
| `SchedSend` quarset / clear, `Evidence` | [af] §4.5 Quarantine set / clear, §4.19 |
| `SchedSend` reserve / rereserve | [af] §4.4 step 5, §4.5 Reserve / Re-reserve (N3) |
| `SchedSend` bind | [af] §4.4 step 6, §4.6 step 3 Adopt |
| `SchedSend` confirm | [af] §4.4 step 7 |
| `SchedSend` void, then remove | [af] §4.6 step 3 Void, §4.7 |
| `Removable` | [af] §4.5 Remove Reserved / Remove Bound |
| `SchedSend` delete | [af] §4.14 step 4, §4.5 Delete |
| `Admit`, `Admissible` | allocadmission and registry validation, [af] §4.5, §4.18 |
| `Commit` | `GuaranteedUpdate`'s etcd compare, [af] §4.6 |
| `Rogue` | cell admin writes under the same admission, [af] §4.18, Q2 |
| `DeleteHost`, `RecreateHost` | admin delete, heartbeat recreate, [af] §4.14 |
| `Shrink` | reported capacity decreases, [af] §4.15 |
| `Touch` | broker delivers a spec change to an unbound copy, [af] §4.16 |
| `CentralDelete`, `UserDelete`, `Gone` | recovery of a replaced incarnation's copy ([af] §4.21), deletion with finalizers |
| `CMRelease` | F-release, [af] §4.5, §4.14 |
| `SessionEnd`, `SessionStart` | computelet session and quiescence, [af] §4.19 |
| `AddFinalizer` | F-add, [af] §4.5 |
| `GateCheck`, `GatePasses` | activation gate, [af] §4.8 |
| `CallCreate`, `ProvDone`, `CallTimeout` | `CreateMachine`, journal intent and Uncertain outcome, [af] §4.19 |
| `Teardown` | `DeleteMachine` and finalizer removal (ungated) |
| `Report`, `Explained` | inventory pass, [af] §4.19 |
| `OpRemoveForeign`, `OpResolve` | operator removes a foreign VM; `journal resolve` |

### Migration.tla

| Model action | Code |
|---|---|
| `HandOff` | `lifecycle/migrate.go` `driveLive` (handedOff recorded with the move to Migrating); new: needs `MigrationTargetReady=True` (B7.4b.13 step 3c) |
| `DeliverHandOff` | `handOff`, `handOffAgain` |
| `StartRollback`, `RollbackCause` | `startRollback`, `lifecycle/migration.go` `RollbackCause`; new cause `TargetRefused` |
| `SwitchOver`, `Advance` | `switchOver`, `advanceTo`; `awaitOutcome` OutcomeSucceeded |
| `RoleActive`, `PruneSource` | the instance controller after the advance |
| `EndSucceeded` | `switchedOver` (`Reached`) |
| `WithdrawPlain`, `DeleteTarget`, `EndRolledBack` | `finishRollback` without hand-off, `withdraw(source, "")`, `epochLeft` |
| `WithdrawNamed`, `OutcomeNone` | `awaitOutcome`, `withdraw(source, handedOff)`, `HandOffOutcome` |
| `FenceBeforeEnd`, `EndByRecovery`, `Recovery*`, `OperatorRecover` | `fenceBeforeEnd`; recovery; `docs/operations.md` resolution of a stranded Complete |
| `CallMigrate`, `MigrateTimeout` | `pkg/computelet/migration.go` `migrateSource` (Migrate, Transient retry) |
| `ProviderMigrate` | CH `pkg/runtime/migrate_source.go` `Migrate` |
| `ReportSource` | `migrateSource`, `answerWithdrawn` (NotStarted), `MigrationOf` |
| `CancelMigration` | `migrateSource` (no endpoint / withdrawn, Running) |
| `Forward` | CH `pkg/migration/relay.go` `runSource`: `freezeBounded`, `complete-forwarded`, Complete |
| `SendFails` | relay ends without `complete-forwarded` (`sendOutcome`: Failed, VMM thawed) |
| `CompleteArrives` | CH target receive-finished (`migrate_target.go` `recordReceive`) |
| `OkArrives` | `complete-acked`, `complete-delivered`, thaw to finish |
| `LoseComplete`, `LoseOk` | stranded relay (`res.Stranded`), `unanswered` |
| `RollForward` | CH `pkg/runtime/rollforward.go` |
| `DeleteSourceMachine`, `DeleteTargetMachine` | `DeleteMachine` on the pruned or released copy |
| `Prepare` | `reconcileTarget`, `prepare` (once); new: the `PrepareMigration` gate |
| `ReportTargetReady` | new: `MigrationTargetReady` ([af] §4.8 Rules) |
| `PromoteNet`, `PromoteVol`, `PromoteMachine`, `SetPromoted` | `promote` (network, volume, machine, Promoted); CH `Promote` needs receive-finished |
| `PromoteUncertain` | an unanswered `Promote`, journal Uncertain ([af] §4.19) |
| `Requarantine`, `ClearQuarantine` | the scheduler's quarantine set and clear ([af] §4.17) |
| `ForeignAppears`, `Overcommit`, `OperatorRemovesForeign` | destination eligibility changes |
