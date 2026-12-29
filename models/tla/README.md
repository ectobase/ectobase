# Protocol models (TLA+)

TLA+ models of the cell protocols in
`docs/specs/2026-12-19-ectobase-cell-allocation-fencing-design.md` (cited as
**[af]**) and, for M5, in the plan `2026-12-23-ectobase-m5-cell-autonomy.md`, checked with TLC. They are the first step of the verification track
for B7.4b.10–.16. The randomized envtest simulator comes later and is not here.
[af] §4.23 makes them permanent core artifacts.

| Model | Protocol | Source of truth |
|---|---|---|
| `Allocation.tla` | fencing tokens, `HostAllocation` reserve / bind / confirm / void / remove, capacity, Host incarnations, quarantine and inventory, the computelet's activation gate | [af] §3, §4.4–4.8, §4.14–4.19 |
| `Migration.tla` | live migration: two attempts, hand-off, cancellation, the point of no return, switch-over, paused receive and promotion, rollback, recovery, the destination's eligibility, and the approved fixes M1–M3 as switches | [af] §4.8 (T1), §4.22, the decision "paused receive mode", plan B B7.4b.13, and the code (below) |
| `WriterHandoff.tla` | effective storage writer authority across hops A → B → C → A, separately from guest execution: the Ceph writer handoff, fence release on evidence, and the four irreversible milestones; and the signed handover, in which the source lets go and no fence is made | [af] §4.24, §4.25; M5 plan 10.20 |
| `HostLost.tla` | the Lost declaration of a host, serialized on its host Lease, and its return: the lost marker CAS, renewals of a marked Lease refused, Lost admitted only on the marker, completion by the next leader; and what becomes of a run of a VM on that host, whose Fence names no host. | [af] §4.21 "Lost serialized on the Lease", plan B B7.4b.17, spec #72; the proposal of 2026-12-24 (a Fence cuts off attachments, not hosts) |
| `JournalResolution.tla` | the resolution of an uncertain journal entry (safe-retry repeat or release, a list of the runtime that shows its effect, a release after a reboot, or the delete of a machine) and the scheduler's continuous per-reason re-quarantine | [af] §4.17, §4.19, plan B B7.4c |
| `PowerOrder.tla` | the power of one machine: calls whose answers are lost and whose copies come late, the runtime's highest generation, the journal's open power-ons and the list that resolves them, a guest that shuts itself down | [af] §4.19, machine.proto `UpdatePowerRequest` |
| `Delegation.tla` | central delegates to a cell a range of epochs of every subject of a Machine, and the cell alone moves it inside the range: delegation, revocation, the cell's Fences, two backends that fail independently, restores of central and of a cell | the M5 plan 3A, 4, 10; its contracts note |
| `SubjectRecord.tla` | the record of a delegation's or an execution's subjects against their grants: late creates, finalizers, releases, the freeze | the M5 plan 10.12, 10.13; contracts note 2, 6 |
| `CellAnswers.tla` | what a backend answers to a cell's release or Fence, and what proves it done; when a network may drop its record | the M5 plan 10.14; contracts note 1.2, 2.5 |
| `AttachmentRelease.tla` | the planned end of an attachment without a Fence: detach, offline move, withdrawal, late and repeated calls, a host lost in the middle, the deletion | M5 plan 10.20; contracts 13.15; the attachment retirement design 3.1 |
| `VolumeClaims.tla` | two Machine keys ask for one Volume while central reads, takes ranges, records grants and clears the holder | instance controller |
| `LiveDisk.tla` | a disk that comes to a guest while it runs, leaves it, is used elsewhere and comes back to the same run, or gives its name to another disk: calls without an answer and calls that arrive late, a live move asked for at any step, a lost host, the deletion | docs/specs/2026-12-28-live-disk-design.md |
| `PlannedMove.tla` | a planned move that reserves first: the attempt, the reservation, the release and the lost target; live, offline and a guest that stands still; several Machines after one place; the same course by a cell inside a delegated range | plan `2026-12-24-ectobase-sim-scenarios.md`, section 10 |
| `PlannedMoveCells.tla` | the offline move of a delegated Machine to another cell: a reservation beside the loan, the end of the loan, the next loan and its first run in the reserved room; each cell cut off or lost at any step | plan `2026-12-24-ectobase-sim-scenarios.md`, section 10 |
| `CellLive.tla` | the live move of a delegated Machine inside its cell: the cell's record and its range, the backend's record, calls that arrive late, the loss of either host and the end of the loan at any step | plan `2026-12-24-ectobase-sim-scenarios.md`, section 10 |
| `Handover.tla` | who is responsible for a VM that moves live between two cells: the loan prepared beside the old one, the change of hands with the promotion of the first disk, and central as the tiebreaker | plan `2026-12-24-ectobase-sim-scenarios.md`, section 10 |
| `ReleaseRecord.tla` | a volume backend's record against every way to write access, under any caller: a rebind, a superseded holder, a target's Promote, the end of a delegation's range | M5 plan 10.20; contracts 13.12 |
| `TicketRule.tla` | the end of an entry on Ceph's blocklist without anybody's word: tickets that seal old rights, open and half-open connections, OSDs that are silent, down, late or purged, monitors that lag, the user that a Fence keeps for its host, and a provider that dies between any two steps | docs/specs/2026-12-24-ectobase-client-fencing-study.md, the ticket rule |
| `ByBinding.tla` | one volume at its provider: each binding has an address of its own, and is over once its host let go of it, or once its entry was made and read back. | M5 plan 10.22, contracts 13.17 |

## Running

```
make models-quick      # the quick set (21 minutes beside other runs)
make models            # every configuration (63 minutes on 16 cores before the plan 10.20 models, which add about 8)
make models-mutations  # the mutation checks (12 minutes on 6 cores)
make models MODELS=quick|mutations   # the same, by name
```

The targets run `check.sh quick|full|mutations` with TLC 2.18 from the
flake's `models` dev shell (`nix develop .#models`; the default dev shell has
it too), so the TLA+ tools are pinned by `flake.lock`. Inside a dev shell they
use its `tlc`. `check.sh` knows the expected outcome of each configuration:
`pass`, or the property a configuration exists to show failing (a finding or a
counterexample scenario). It exits non-zero when an outcome differs.

TLC's memory is set explicitly: `TLC_HEAP` (the Java heap, default `3g`) and
`TLC_OFFHEAP` (the fingerprint set, default `2g`). The defaults fit a 6 GiB
memory cap:

```
systemd-run --user --scope -q -p MemoryMax=6G -p MemorySwapMax=0 nix develop -c make models
```

One configuration by hand:

```
nix develop .#models -c models/tla/run.sh MCMigration ScnDeathBeforeCommit -difftrace
```

`MCAllocation.tla`, `MCMigration.tla`, `MCWriterHandoff.tla`,
`MCHostLost.tla` and `MCDelegation.tla` are the model-checking modules; each `.cfg` is one
configuration.

### What runs when

[Continuous integration](../../docs/contribute/ci.md#models) describes it. In short: a pull request runs the
configurations and mutations that it touches (`select.sh changed`), directly or through the code
that a model describes (`code-paths`). Everything runs once a week, and on a pull request with the
label `models:full`, which a change of how a protocol works should have.

| File | What it is for |
|---|---|
| `check.sh` | the lists of all configurations and mutations with what each must give; runs a set, or those on its input |
| `select.sh` | chooses from these lists: what a change touches, or a part of a set for one of several runners |
| `code-paths` | which code each module describes; add a new module here (`select.sh check`) |
| `seconds` | how long the long configurations take on a runner, to balance the parts |

A counterexample that was found stays as a regression fixture: a `Scn*.cfg` that must keep failing on
the unfixed variant and a `Scn*Fixed.cfg` that must pass, written up under "Counterexample scenarios"
below.

When a fix lands in the code, its finding's configuration moves from "fails"
to "pass" in `check.sh` in the same commit, and the counterexample stays as a
`*PreFix` configuration that must keep failing.

## Results

TLC 2.18, 16 workers. "Distinct" is the number of distinct states.

| Configuration | Set | What it covers | Outcome | Distinct | Time |
|---|---|---|---|---|---|
| `MCAllocation` | full | 2 hosts × capacity 1, 2 copies, 2 scheduler processes, one leader change, one client time-out or cell agent spec change | pass | 3,391,478 | 39 s |
| `MCAllocationOneHost` | full | 1 host × capacity 1 contended by 2 copies, two leader changes, two faults | pass | 11,096,815 | 1 min 59 s |
| `MCAllocationIncarnation` | full | Host deleted and recreated, stalled requests, ERI time-outs, one leader change | pass | 33,090,780 | 5 min 40 s |
| `MCAllocationShrink` | full | capacity 2 → 1 under 2 copies, stalls, user deletes, one leader change | pass | 27,075,626 | 4 min 20 s |
| `MCAllocationBoot` | full | from no records: create quarantined, inventory, clear; user deletes | pass | 7,473,608 | 1 min 28 s |
| `MCAllocationRogue` | quick | 1 host, a cell admin writing anything under the same admission | pass | 1,084,217 | 12 s |
| `MCAllocationIncSmall` | quick | incarnations with one scheduler process (mutation runs) | pass | 393,783 | 4 s |
| `MCAllocationLive` | full | liveness (`EventuallySettled`, `OrphansReleased`): 1 host × capacity 2, 2 copies, one leader change, one fault | pass | 2,232,707 | 7 min 21 s |
| `MCAllocationLiveIncarnation` | quick | the same liveness across a Host recreation (2 hosts, 1 scheduler) | pass | 435,495 | 1 min 33 s |
| `MCAllocationNoHoldAddedAfterRetirement` | quick | [af] §4.5 F-add "stable" claim | fails (P1) | 4,361 | < 1 s |
| `MCAllocationNoEntryRemovedUnderHold` | quick | [af] §4.8 "Stability" claim | fails (P1) | 26,730 | 1 s |
| `MCMigration` | quick | before the fixes: safety with recovery, 3 faults | pass | 269,303 | 3 s |
| `MCMigrationStrict` | quick | before the fixes, no recovery: strictly one executing copy | pass | 101,209 | 1 s |
| `MCMigrationLive` | quick | before the fixes: liveness | fails (M1) | 600 | < 1 s |
| `MCMigrationQuar` | quick | before the fixes: execution only via an issued `Promote` | fails (M2) | 355 (to the violation) | < 1 s |
| `MCMigrationRB` | quick | M3 as built (`FixM3`): a rolled-back attempt never transferred | pass | 1,556 | < 1 s |
| `MCMigrationRBPreFix` | quick | before the M3 fix: the same | fails (M3) | 1,073 (to the violation) | < 1 s |
| `MigrationFixed` | quick | the fixes, one attempt, 3 of 7 faults (time-out, lost Complete / OK / Promote answer, foreign machine, overcommit, recovery): safety, G1, G3, liveness | pass | 198,398 | 16 s |
| `MigrationFixedStrict` | quick | the fixes, no recovery and no VMM death: strictly one executing copy | pass | 103,280 | 1 s |
| `MigrationFixedPaused` | full | the fixes under destination faults: VMM death, target provider restart, lost answers, foreign machine, recovery; the three death scenarios | pass | 490,653 | 1 min 34 s |
| `MigrationFixedTwo` | full | the fixes, two attempts, cancel and provider faults (time-out, duplicate Migrate, target lost, lost cancel answer, provider restart) | pass | 3,941,894 | 11 min 03 s |
| `Scn*` | quick (`ScnLateOldRequestFixed`: full) | the counterexample scenarios, below | as listed | ≤ 71,029 (`ScnLateOldRequestFixed`: 3,209,814) | ≤ 8 s (`ScnLateOldRequestFixed`: 9 min 02 s) |
| `WriterHandoff` | quick | the fixed Ceph handoff, A → B → C → A, one volume, 3 of: partition (reconnect, delayed I/O), provider downtime, reboot, host reuse, remap; liveness and cleanup | pass | 292,318 | 20 s |
| `WriterHandoffTwoVolumes` | quick | the same with two volumes and two hops (partial promotion) | pass | 863,283 | 1 min 04 s |
| `WriterHandoffOob` | quick | a blocklist entry removed out of band: every breach is detectable, execution stays authorized | pass | 57,084 | 1 s |
| `WriterHandoffOobBreach` | quick | the same: an out-of-band removal is a breach | fails (S2) | 673 (to the violation) | < 1 s |
| `WriterHandoffExpiry` | quick | today's expiring fence, a partitioned old writer | fails (S1) | 329 (to the violation) | < 1 s |
| `WriterHandoffRenew` | quick | fences renewed while the provider is up, lapsing in an outage | fails (S1) | 277 (to the violation) | < 1 s |
| `HandoffSignedClean` | quick | the signed handover, A → B → C → A, one volume behind a cache, no deadline; 2 of: partition, provider downtime, host reuse, remap, a migration that fails and is tried again; liveness, and no exclusion at any time | pass | 92,460 | 6 s |
| `HandoffSigned` | quick | the same over two hops with every fault and the deadline Fence; 2 of the above, reboot, failed flush, loss of the paused target; liveness | pass | 2,595,054 | 3 min 24 s (beside other runs) |
| `HandoffSignedTwoSmall` | quick | two volumes, one written through and one behind a cache, one hop, 1 fault | pass | 1,803,880 | 2 min 59 s (beside other runs) |
| `HandoffSignedTwo` | full | the same with 2 faults, also provider downtime and remap | pass | 5,956,434 | 19 min 39 s (beside other runs) |
| `HandoffSignedAfterCommit` | full | the source lets go only after central's commit | pass | 1,058,970 | 1 min 56 s (beside other runs) |
| `HandoffSignedLie` | quick | a carrier reports a success that did not happen and asks to let go at any time | pass | 690,388 | 7 s |
| `HandoffSignedDrop` | quick | a carrier drops every statement | pass | 446,330 | 33 s |
| `HandoffSignedDrained` | quick | a runtime that writes through and drains its requests before the success, two hops, 2 of: partition, reboot, failed flush, cancel, loss of the paused target; liveness | pass | 137,452 | 11 s |
| `HandoffSignedUndrained` | quick | a runtime that reports the success while a request is on its way | fails (R9) | 116 (to the violation) | < 1 s |
| `HandoffSignedEarly` | quick | the source lets go after the freeze, before the success | fails (R1) | 261 (to the violation) | < 1 s |
| `HandoffSignedForgets` | quick | after a reboot nothing refuses to stage what the plugin forgot | fails (R2) | 481 (to the violation) | < 1 s |
| `HandoffSignedReachMixed`, `HandoffSignedReachCold` | quick | reachability: the guest goes on after one release and one Fence; the cold start is needed | fails (as it must) | 82,316; 817 | 1 s |
| `Release` | quick | detach and offline moves over three epochs, cancelled and withdrawn; liveness, no exclusion | pass | 834 | < 1 s |
| `ReleaseFaults` | quick | the same with failed flushes, reboots and an operator's Fence | pass | 74,297 | 6 s |
| `ReleaseHostLost` | quick | the same with a host that is lost before or in the middle of a move, its guest perhaps running; it comes back later | pass | 76,146 | 6 s |
| `ReleaseAlone` | quick | the same without a failed flush and without an operator: hosts reboot or are lost, and every wait ends by itself | pass | 21,368 | 2 s |
| `ReleaseDelete` | quick | the Machine is deleted in the end, on a host that lives, reboots or is lost; liveness: nothing is left | pass | 13,556 | 2 s |
| `ReleaseStuck` | quick | the source never answers: the move waits and is taken back | pass | 16 | < 1 s |
| `ReleaseOvertaken` | quick | the first `Unpublish` overtakes its `Publish` and stores nothing | fails (R3) | 108 (to the violation) | < 1 s |
| `VolumeClaims` | quick | two workers, arbitrary changes of intent and stale holder indexes, delayed writes to either object, five ranges | pass | 210,604 | 3 s |
| `VolumeClaimsReach` | quick | both read the same free Volume before either takes it and each in turn gets a grant | fails `NeverHandedOver` as expected | about 2,200 (to the violation) | < 1 s |
| `LiveDisk` | quick | one volume that comes to a running guest four times; two live moves asked for at any step; calls get lost, another disk leaves, a move is taken back; liveness: every wait ends | pass | 58,429 | 2 s |
| `LiveDiskEnds` | quick | the same with one move, a host that is lost and a Machine that is deleted, at any step | pass | 99,978 | 2 s |
| `LiveDiskReach` | quick | reachability: a guest moves with a disk that came live, gives it back there and gets it again | fails (as it must) | 415 (to the violation) | < 1 s |
| `LiveDiskSwap` | quick | two volumes in turns under one name, three times, while the host may still have the one before; one live move; every fault of the two above | pass | 657,380 | 14 s |
| `LiveDiskSwapReach` | quick | reachability: the guest has the new volume of a name while the one before is still staged | fails (as it must) | 565 (to the violation) | < 1 s |
| `ReleaseRecord` | full | three epochs, two binding revisions: every call of a backend in any order | not run in full: 503,664,494 distinct states without a violation, stopped by a full disk | 39,328,467 were left in the queue | 3 h 2 min |
| `ReleaseRecordSmall` | quick | the same with two epochs | pass | 552,905 | 3 s |
| `ReleaseRecordReach` | quick | reachability: a rebind, the end of a range and a promotion in one run, and the last epoch writes without an exclusion | fails (as it must) | 1,022,342 | 4 s |
| `TicketRuleOne` | quick | one attachment, one OSD, two processes of the provider: every fault at any step | pass | 94,314 | 5 s (2 workers) |
| `TicketRuleShared` | quick | two attachments that state one address, one process | pass | 4,135,804 | 1 min 19 s (2 workers) |
| `TicketRuleLive` | quick | two OSDs: once the client has let go and every OSD answers, the entry goes; liveness | pass | 2,751,250 | 5 min 09 s (4 workers, a busy machine) |
| `TicketRuleRestart` | quick | one OSD, and the numbers of the secrets begin anew once; safety and liveness | pass | 1,926,062 | 4 min 25 s (4 workers, a busy machine) |
| `TicketRuleReach` | quick | the rule does end an entry | fails `NeverGoes` as expected | 2,227,134 (to the violation) | 42 s (2 workers) |
| `TicketRuleReachBeside` | quick | also while another attachment with the same address has a connection | fails `NeverGoesBeside` as expected | 2,284,992 (to the violation) | 43 s (2 workers) |
| `TicketRuleReachIdle` | quick | also while a client of the kept user has logged in anew and is connected, without the right to write | fails `NeverIdle` as expected | 2,404,257 (to the violation) | 1 min 00 s (2 workers) |
| `TicketRuleCalls` | quick | one attachment, one OSD, one process; a Fence and the calls that give a user rights, step by step, two at once: each may freeze, lose the volume's lock or die | pass | 7,726,102 | 1 min 25 s (4 workers) |
| `TicketRuleReachCalls` | quick | the rule does end an entry there too | fails `NeverGoes` as expected | 3,113,068 (to the violation) | 23 s (4 workers) |
| `TicketRuleReachRefused` | quick | a call finds the obligation, and gives the kept user nothing | fails `NeverRefused` as expected | 21,066 (to the violation) | 2 s (4 workers) |
| `TicketRule` | full | one attachment, two OSDs, two processes | pass | 19,742,738 | 4 min 14 s (4 workers) |
| `ByBinding` | quick | two bindings of one volume, two hosts that restart once each: every call from anybody, late or again, for an earlier boot too; the plugin's record may go with a restart; two volumes' attachments may have one address; safety | pass | 709,247 | 8 s (4 workers) |
| `ByBindingEpochs` | full | the same with three bindings, each of an epoch of its own | pass | 50,421,170 | 10 min (4 workers) |
| `ByBindingAgain` | full | the same with three bindings of two epochs, one of them bound again | pass | 11,786,337 | 1 min 27 s (4 workers) |
| `ByBindingLive` | quick | one host; liveness: once core wants the volume free, it is | pass | 60,492 | 4 s |
| `ByBindingRestore` | quick | the same, and the cell forgets what it granted | fails `NextGetsIn` as expected: nobody asks for the end of a binding that core forgot, and the next holder is refused until an operator has the epochs before it fenced | about 110,000 (to the violation) | 4 s |
| `HostLost` | quick | Lost serialized on the Lease: renewals, a session restart, a Host recreation, the return, two failovers with a late write; safety and liveness (`DeadHostDeclaredLost`, `ReturnedComesBack`) | pass | 27,916 | 3 s (4 workers) |
| `HostLostRun` | quick | the same with one failover, and a run of a VM on the host: its record is closed for a move or for the loss, on an old word too; the host may be back before the Fence is made, and lets go then; the Machine may be held; safety and liveness | pass | 447,524 | 1 min 10 s (4 workers, a busy machine) |
| `HostLostOpenFence` | quick | the same, and the Fence may stay open for good: a host that is back lets go of the closed run all the same | pass | 447,524 | 48 s (4 workers, a busy machine) |
| `HostLostUntold` | quick | the same | fails `WorkNeverMeets` as expected: a host is back, the run's record is closed, and its cell was not told yet, so it places new work beside the copy | to the violation | < 5 s |
| `HostLostSkew` | quick | `LostSerialized` alone (the mutations of the write skew) | pass | 27,916 | < 1 s |
| `MCJournalResolution` | quick | one attachment at a provider promising safe retry: a timed-out attach, its delayed original, the repeat, a list, a release and detach, foreign machines, stale inventories, a reboot at any step | pass | 433,557 | 6 s |
| `MCJournalResolutionNoPromise` | quick | the same at a provider promising nothing | pass | 153,980 | 3 s |
| `MCJournalResolutionMachine` | quick | the same for a machine at a runtime that never creates a deleted id again: a delete whose answer may be lost, a restart of the runtime | pass | 1,683,694 | 9 s |
| `MCJournalResolutionMachinePromise` | quick | the same at a runtime that promises safe retry of the create: its exact repeat goes on under the quarantine | pass | 2,375,660 | 17 s |
| `MCJournalRepeat` | quick | the attach of a machine that runs, repeated at each resync, at a provider promising nothing: a repeat answered, timed out or cut off by a crash, its late copy, the compaction that drops the older entry, a release, a reboot at any step | pass | 15,096 | 1 s |
| `MCJournalRepeatPromise` | quick | the same at a provider promising safe retry | pass | 82,877 | 1 s |
| `MCJournalRepeatMachine` | quick | the same for the `CreateMachine` of a machine that runs, at a runtime that may restart | pass | 346,612 | 5 s |
| `PowerOrder` | quick | four generations, any copy of any call at any time: a power-on that the list or a later power-off resolved starts no guest that is to be off, and a machine reported stopped is started by no earlier call. The "off" is also sent to a machine that shows off, while a power-on is open. A list resolves nothing while two power-ons are open | pass | 15,679 | 1 s |
| `PowerOrderOffUnsent` | quick | as it was before: no "off" goes to a machine that shows off, so a late power-on starts it, until the next pass | fails (finding, closed by `PowerOrder`): `StoppedStays` | to the violation | 1 s |
| `Delegation` | quick | two assignments, each delegated or undelegated, in either cell; every message delayed and repeated, partial delegation and partial revocation | pass | 147,521 | 6 s |
| `DelegationCell` | quick | one assignment, W = 3, two hosts: two local moves, late writes, a restore of the cell's etcd | pass | 1,474,385 | 42 s |
| `DelegationVolume` | quick | one assignment, two hosts: subjects recorded, frozen, fenced, released and removed in separate steps, late writes | pass | 1,782,423 | 42 s |
| `DelegationVolumeTwo` | quick | a volume comes and goes, with a revocation and a replacement, W = 1 | pass | 637,691 | 22 s |
| `DelegationVolumeAgain` | quick | a volume is removed and comes back in the same assignment, with a second range: the moves of the cell, W = 2 | pass | 518,360 | 31 s (4 workers) |
| `DelegationInterfaceAgain` | quick | the same for an interface, at the network | pass | 518,360 | 46 s (4 workers) |
| `DelegationReturns` | quick | a cell returns after its Machine moved, also restored from a backup; its delegation over at one backend and not at the other | pass | 566,858 | 25 s |
| `DelegationRogue` | quick | three assignments; both cells send any call at any epoch at any time | pass | 711,595 | 49 s |
| `DelegationRestoreSmall` | quick | central restored from any earlier state (also in the middle of a revocation), delegated and undelegated, W = 1 | pass | 513,526 | 24 s |
| `DelegationCentralForgets` | quick | central restored to before it added a volume: the backends keep it safe | pass | 711,159 | 21 s |
| `DelegationLocalLive` | quick | liveness `LocalRecoveryCompletes`: a local recovery completes with central down for good; the volume's counter runs apart | pass | 6,867 | 3 s |
| `DelegationRevokeLive` | quick | liveness `RevocationCompletes`: a revocation, partial or interrupted by a crash or a restore of central, completes | pass | 161,421 | 44 s |
| `DelegationCellForgetsLive` | quick | liveness `RestoredCellRecovers`: a cell restored to before a volume was added gets out again (rule 8), W = 4 | pass | 15,956 | 2 s |
| `DelegationUnfenceKeepsOnly` | quick | rule 1 without rule 2 | pass | 128,593 | 5 s |
| `DelegationFenceRecordsOnly` | quick | rule 2 without rule 1: each is enough alone (delegated Machines) | pass | 128,593 | 7 s |
| `SubjectRecordCentral` | quick | the record of an assignment: late creates and deletes, removal, re-adding, Fence, release | pass | 2,602,722 | 44 s |
| `SubjectRecordCell` | quick | the record of an execution, with the cell agent's phase | pass | 2,353,804 | 29 s |
| `SubjectRecordCentralLive` | quick | its liveness in central | pass | 16,296 | 5 s |
| `SubjectRecordCellLive` | quick | its liveness in the cell | pass | 29,824 | 7 s |
| `CellAnswers` | quick | every release or Fence of any cell, for any delegation ever accepted | pass | 555,144 | 55 s (4 workers) |
| `CellAnswersGoneSmall` | quick | the same with two delegations, one of which may be prepared, and the record goes once the Machine is gone (networks) | pass | 47,506 | 2 s (4 workers) |
| `DelegationAsWritten` | quick | sections 3A and 10.1–10.10 alone (D1) | fails: `RevokedNoAccess` | 166 (to the violation) | 1 s |
| `DelegationAsWrittenRestore` | quick | without rule 3, central restored (D2) | fails: `OneHolder` | 38,210 (to the violation) | 1 s |
| `DelegationReissue` | quick | a restored central writes an epoch that it handed out before (D7) | fails: `IssuedDisjoint` | 309 (to the violation) | 1 s |
| `DelegationCentralForgetsVolume` | quick | a restored central replaces an assignment and leaves out the volume it forgot (D7) | fails: `ReplacementAfterRevocation` | 8,507 (to the violation) | 1 s |
| `DelegationCellForgets` | quick | without rule 8, a cell restored to before a volume was added (D8) | fails: `OneHolder` | 44,074 (to the violation) | 1 s |
| `SubjectRecordNoSweep` | quick | without rule 9 (D9) | fails: `OrphanGoes` | 19,395 (to the violation) | 4 s |
| `SubjectRecordFrozenEntry` | quick | without rule 10 (D10) | fails: `RecordEmpties` | 29,210 (to the violation) | 2 s |
| `CellAnswersEarly` | quick | without rule 14 | fails: `DoneIsExcluded` | 11,967 (to the violation) | 1 s (4 workers) |
| `CellAnswersNotDelegated` | quick | without rule 14, `NOT_DELEGATED` taken as done | fails: `DoneIsExcluded` | 2,839 (to the violation) | 1 s (4 workers) |
| `PlannedMove` | quick | one Machine leaves a drained host, live and offline, two attempts, two places, two faults (host lost, the place taken, cancelled, failed transfer, deleted) | pass | 2,414 | < 1 s |
| `PlannedMoveTwo` | quick | two hosts drained at once, one place left: one Machine moves, the other runs on | pass | 451 | < 1 s |
| `PlannedMoveEnough` | quick | two hosts drained at once, a place for each: both move | pass | 503 | < 1 s |
| `PlannedMoveNowhere` | quick | no other host: the Machine runs on | pass | 17 | < 1 s |
| `PlannedMovePaused` | quick | a guest that stands still, on the only host: offline brings it back there | pass | 15 | < 1 s |
| `PlannedMoveCell` | quick | two hosts drained, one place, two faults, by a cell that may leave no epoch out | pass | 21,495 | 1 s |
| `PlannedMoveLarge` | quick | the same by central, live and offline, two attempts each | pass | 61,091 | 3 s |
| `PlannedMoveReachReplaced` | quick | reachability: the target host is lost between release and start, and the next epoch follows | fails: `NeverReplaced` | 175 (to the violation) | < 1 s |
| `PlannedMoveReachContended` | quick | reachability: one Machine is released while the other, after the same place, gives up | fails: `NeverContended` | 92 (to the violation) | < 1 s |
| `PlannedMoveCells` | quick | a delegated Machine moves to the other of two cells, two attempts; each connection breaks and returns, and two faults (cut off, cell lost, reserved host lost, room taken, cancelled) | pass | 7,096 | 1 s |
| `PlannedMoveCellsThree` | quick | the same with three cells | pass | 77,497 | 7 s |
| `PlannedMoveCellsRoom` | quick | broken connections, and others that want the room: the VM that was stopped for it runs again | pass | 1,613 | 1 s |
| `PlannedMoveCellsClean` | quick | no fault: the Machine moves | pass | 36 | < 1 s |
| `PlannedMoveCellsNowhere` | quick | no other cell has room: the VM runs on | pass | 74 | < 1 s |
| `PlannedMoveCellsReachElsewhere` | quick | reachability: the place is lost after the loan ended, and the next loan goes anywhere | fails: `NeverLentElsewhere` | 699 (to the violation) | < 1 s |
| `PlannedMoveCellsReachCut` | quick | reachability: the new cell is cut off while the VM is down | fails: `NeverCutWhileDown` | 310 (to the violation) | < 1 s |
| `CellLive` | quick | a cell moves a delegated Machine live inside its range: two attempts, two faults (host lost, transfer failed, taken back, loan revoked), and calls to the backend that arrive late | pass | 14,806 | 2 s |
| `CellLiveClean` | quick | no fault: the VM is on another host and never started anew | pass | 35 | < 1 s |
| `CellLiveReachSecond` | quick | reachability: the second attempt moves the guest, at the epoch after the first one's | fails: `NeverSecondTry` | 4,740 (to the violation) | < 1 s |
| `CellLiveReachForward` | quick | reachability: the attempt is given up, but the guest had left already | fails: `NeverRollsForward` | 1,331 (to the violation) | < 1 s |
| `CellLiveLarge` | full | four hosts, three attempts, three faults | pass | 720,473 | 40 s |
| `Handover` | quick | two disks, two attempts, three faults (failed transfer, a guest's process, a host or a cell lost, the new cell declared Lost while it lives, anybody cut off from the backends, a deletion); liveness, and that a loan that is over never becomes valid | pass | 601,565 | 214 s with other load beside it |
| `HandoverTargetHost` | quick | one disk, one attempt, two faults, the host of the new cell lost before the takeover among them: the VM runs again without that host | pass | 8,457 | 1 s |
| `HandoverTargetHostLarge` | full | the same fault beside those of `Handover`, with two disks, two attempts and three faults | pass | 730,850 | 255 s with other load beside it |
| `HandoverUntold` | quick | one disk, two attempts, two faults: the guest ends before or after its host was told to send it. The old cell starts it again by itself in the first case; in the second it may be that nobody can say where the guest is, and central decides | pass | 20,436 | 4 s |
| `HandoverReachUntold`, `HandoverReachLost` | quick | reachability: the old cell starts the VM again although its host never said a word, as it was never told; central starts it anew after the old cell lost it on its way, with every host alive | fail: the invariant of the same name without `Handover` | up to 431 (to the violation) | < 1 s |
| `HandoverCentralAway` | quick | central goes for good at any moment: the move ends without it | pass | 428 | < 1 s |
| `HandoverMany` | quick | the same with four faults, central lost for good among them; safety only | pass | 2,394,351 | 38 s with other load beside it |
| `HandoverRefused` | quick | the same with three faults, a central that errs (it gives an attempt up by an old read) and backends that keep to the contract: they do not take back a loan that is valid. Without that refusal it fails (`giveUpOldRead` in `HandoverMany`) | pass | 1,934,410 | 64 s with other load beside it |
| `HandoverReachMoved`, `HandoverReachBack`, `HandoverReachCentralAway`, `HandoverReachAnew`, `HandoverReachSecond`, `HandoverReachLateTake`, `HandoverReachNextCell` | quick | reachability: the guest runs in the new cell; the old one starts it again after its process ended; the new cell takes over while central is away; central starts the VM anew; the second attempt moves it; and it does so while a promotion of the first may still arrive; the first new cell is Lost before the order, and the second attempt moves it | fail: the invariant of the same name without `Handover` | up to 2,362 (to the violation) | < 1 s |
| `DelegationReachLocal` | quick | reachability: a local move with central down (the invariant that denies it must fail; so for all of them) | fails: `NeverMovedWithoutCentral` | 2,795 (to the violation) | 1 s |
| `DelegationReachRevoke` | quick | reachability: central crashes with one of two backends revoked | fails: `NeverCrashedHalfRevoked` | 235 (to the violation) | 1 s |
| `DelegationReachReplace` | quick | reachability: a replacement runs in the other cell | fails: `NeverReplacementRuns` | 6,808 (to the violation) | 2 s |
| `DelegationReachRestore` | quick | reachability: a restored central delegates again above a range it forgot | fails: `NeverRecoveredFromRestore` | 361,570 (to the violation) | 12 s |
| `DelegationReachVolume` | quick | reachability: a move with an added volume | fails: `NeverMovedWithVolume` | 20,240 (to the violation) | 2 s |
| `DelegationReachAgain` | quick | reachability: a volume that was used, removed and added again moves with its Machine | fails: `NeverMovedWithSecondRange` | 193,591 (to the violation) | 9 s (4 workers) |
| `DelegationReachInterfaceAgain` | quick | the same for an interface | fails: `NeverMovedWithSecondRange` | 193,241 (to the violation) | 10 s (4 workers) |
| `DelegationReachForgotRange` | quick | reachability: a restored central gives an interface a range that its backend had accepted already | fails: `NeverSameRangeAgain` | 6,511 (to the violation) | 1 s |
| `DelegationOffsets` | full | `Delegation`, delegated only, with the counters of the volume and of the interface running apart (`v + k`, v ≠ N) | pass | 2,043,745 | 3 min 51 s (4 workers) |
| `DelegationLateWrite` | full | writes of deposed controllers land late: central's `Active`, a cell's epoch and binding | pass | 1,580,851 | 1 min 1 s |
| `DelegationVolumeAgainTwo` | full | the same with a revocation and a replacement, W = 1 | pass | 4,240,390 | 4 min 28 s (6 workers) |
| `DelegationInterfaceAgainTwo` | full | the same for an interface, at the network | pass | 4,240,390 | 5 min 46 s (6 workers) |
| `DelegationInterfaceForgetsOne` | full | central restored to before an interface came back in the same assignment: it may give out the same epochs again, W = 1 | pass | 4,126,615 | 3 min 40 s (8 workers) |
| `DelegationVolumeRecordOnly` | full | `DelegationVolume` without rule 8: the frozen record alone keeps one holder | pass | 1,782,423 | 40 s |
| `DelegationCellForgetsFixed` | full | `DelegationCellForgets` with rule 8: safety | pass | 4,777,206 | 1 min 36 s |
| `DelegationCellForgetsLiveHosts` | full | `DelegationCellForgetsLive` with two hosts | pass | 180,880 | 23 s |
| `DelegationRestore` | full | central restored from any earlier state, with local moves (W = 2) | pass | 9,987,703 | 5 min 27 s |
| `DelegationRogueRestore` | full | hostile cells and a restored central, three delegated assignments, W = 1 | pass | 12,128,365 | 7 min 57 s |
| `DelegationThree` | full | three assignments in a row, W = 1 | pass | 177,046 | 7 s |
| `CellAnswersPrepared` | full | `CellAnswers`, and a delegation may be prepared beside the active one | pass | 2,022,673 | 2 min 44 s (4 workers) |
| `CellAnswersGone` | full | `CellAnswers`, and the record goes once the Machine is gone | pass | 1,202,696 | 34 s (4 workers) |
| `CellAnswersGonePrepared` | full | both, three delegations | pass | 4,553,314 | about 4 min (4 workers) |

### Model validation by mutation

Each row drops one check, as [af] §7 #10 does for the specs, and must make a
property fail (`make models-mutations` runs every row). If that is an invariant,
the run checks it alone, so that it names no other that fails too. A mutation that still
passes means the check is not load-bearing for the modelled invariants
(stated as a finding where it matters). For a liveness failure TLC does not
name the property; the table names the one the configuration checks.

| Mutation (`Mutation = …`) | Mechanism | Configuration | Result |
|---|---|---|---|
| `removeIgnoresRv`: Remove Reserved without the rv condition | [af] §7 #10 (d) | `MCAllocationRogue` | `NoPrematureRelease` fails |
| `bindIgnoresEntry`: B-bind without the reservation | (b) | `MCAllocationRogue` | `NoPrematureRelease` fails |
| `reserveIgnoresCapacity` | (c) | `MCAllocationRogue` | `CapacityHolds` fails |
| `clearIgnoresUnresolved` | (p)-like | `MCAllocationIncSmall` | `StrictNoUnaccountedExecution` fails |
| `noQuiescence`: a session ends while its CreateMachine is in flight, unjournalled | [af] §4.19 | `MCAllocationIncSmall` | `StrictNoUnaccountedExecution` fails |
| `createUnquarantined` | (o) | `MCAllocationIncSmall` | `StrictNoUnaccountedExecution` fails (passes on `MCAllocationBoot`: a new host has no foreign VM) |
| `bindIgnoresHostUID` | (f) | `MCAllocationIncSmall` | passes (note N2; not in `make models-mutations`) |
| `fAddIgnoresUID` | (g), half | `MCAllocationIncSmall` | passes (note N2; not in `make models-mutations`) |
| `clearIgnoresNonce` | (u) | `MCAllocationIncSmall` | passes (note N3; not in `make models-mutations`) |
| `powerOnBypasses`: an ordinary power-on resumes a received copy | M2: received ≠ stopped | `MigrationFixed` | `StartsOnlyViaIssuedPromote` fails |
| `relayFallback`: the relay forwards a plain Complete | M2: fail closed, no fallback | `MigrationFixed` | `StartsOnlyViaIssuedPromote` fails |
| `restartResumes`: a restarted provider derives "running" from receive-finished | M2: restart never resumes | `MigrationFixedPaused` | `StartsOnlyViaIssuedPromote` fails |
| `absentIsSuccess`: `Promote` with no VMM answers success | M2/M4: absent is loss | `ScnDeathBeforePromoteFixed` | `PromotedOnlyIfResumed` fails |
| `resumeNotIdempotent`: a repeated `Promote` calls `vm.resume` again | M2: durable promotion state | `ScnDeathAfterResumeFixed` | liveness (`CommittedDestinationExecutes`) fails: the `Promote` errors forever |
| `gateIgnoresQuarantine`: an open completion skips the quarantine check | M1: only its own quarantine is waived | `MigrationFixed` | `IssuesOnlyWithPermission` fails |
| `noTombstone`: a cancel of an unknown attempt writes nothing | M3: tombstones | `ScnCancelRespLostFixed` | `NoTransferAfterRollback` fails |
| `cancelNotPersisted`: a tombstone is acknowledged before it is written | M3: persist, then acknowledge | `ScnRestartAfterCancelFixed` | `ScnRestartAfterCancel` fails |
| `stageReadWrite`: the target staged with a normal read-write map (today's provider) | [af] §4.24: staged without writer authority | `WriterHandoff` | `WriterAuthority` fails |
| `skipVerify`: the destination is granted before the blocklist is read back | [af] §4.24 Promote step 2 | `WriterHandoff` | `OnlyAuthorizedWriter` fails |
| `noRevoke`: the old attachment's credentials are kept | [af] §4.24 Promote step 3 | `WriterHandoff` | `OnlyAuthorizedWriter` fails (the old node remaps rw into the lock-free window) |
| `incarnationIsEvidence`: a new Host incarnation counts as evidence for release | [af] §4.25, requirement 13 | `WriterHandoff` | `OnlyAuthorizedWriter` fails |
| `hostWideBlocklist`: the old host is blocklisted, not the old instance | requirement 18 | `WriterHandoff` | `ExecutionAuthorized` fails (A → B → C → A: the returning host's new client is fenced) |
| `partialResume`: the runtime `Promote` after some volumes | [af] §4.24, requirement 16 | `WriterHandoffTwoVolumes` | `ExecutionAuthorized` fails |
| `breakAnyLock`: the lock is broken whoever holds it | [af] §4.24 Promote step 4 | `WriterHandoff` | passes (note N8; not in `make models-mutations`) |
| `signWithoutRefusal`: the plugin signs without recording that it stages the attachment no more | design 1.3 | `HandoffSignedClean`, `Release` | `OnlyAuthorizedWriter`, `OnlyHolderWrites` fail |
| `acceptOtherEpoch` / `acceptOtherVolume`: a statement of an older epoch, or of the Machine's other volume, counts | design 1.3 | `HandoffSignedClean`, `Release` / `HandoffSignedTwoSmall` | `OnlyAuthorizedWriter`, `OnlyHolderWrites` fail |
| `trustCarrier`: a carrier's word counts without a statement | design 1.3 | `HandoffSignedClean`, `Release` | `OnlyAuthorizedWriter`, `OnlyHolderWrites` fail |
| `acceptUnsure`: a statement after a failed flush counts as a release | plan 10.20 | `HandoffSigned`, `ReleaseFaults` | `OnlyAuthorizedWriter`, `OnlyHolderWrites` fail (a write already sent lands beside the new writer) |
| `resumeUnsure`: the target resumes the guest's memory after an uncertain flush | plan 10.20 | `HandoffSigned` | `NoLostAck` fails |
| `anyIsComplete`: the gate resumes the memory if one volume is complete, not every one | contracts 13.7 | `HandoffSignedTwoSmall` | `NoLostAck` fails |
| `unknownIsComplete`: a last writer that is not the source counts as complete | contracts 13.15 | `HandoffSignedTwoSmall` | `NoLostAck` fails |
| `durableExcusesUnknown`: a runtime that writes through excuses a last writer that is not the source | contracts 13.7 | `HandoffSignedTwoSmall` | `NoLostAck` fails |
| `stageByOldName`: a plugin stages an attachment of an earlier boot, which it forgot | contracts 13.17 | `ReleaseFaults` | `OnlyHolderWrites` fails |
| `lostWithoutFence`: a release or a deletion on a lost host ends without a Fence | contracts 13.14 | `ReleaseHostLost`, `ReleaseDelete` | `OnlyHolderWrites` fails |
| `ignoreConflict` lets the worker record a range after the guarded take failed | instance controller | `VolumeClaims` | `RecordedHasHolder` fails |
| `foreignRelease` lets a previous holder's worker send a clear for the current holder | instance controller | `VolumeClaims` | `OnlyHolderClears` fails |
| `noMark` leaves the assignment version unchanged when releasing the Volume | instance controller | `VolumeClaims` | `OneMachine` fails |
| `lateRelease` clears without the Volume's resource version | instance controller | `VolumeClaims` | `RecordedHasHolder` fails |
| `ignoresRecord` checks only for attachments when clearing a holder | instance controller | `VolumeClaims` | `RecordedHasHolder` fails |
| `ignoresOrder`: the runtime takes an `AttachVolume` that was sent before its last `DetachVolume` | live disk design | `LiveDisk` | `DiskIsStaged` fails |
| `detachByRecord`: `DetachVolume` answers by the runtime's record, not by what the machine has | live disk design | `LiveDisk` | `DiskIsStaged` fails |
| `unstageWhileOpen`: the host lets go while an `AttachVolume` has no known outcome | live disk design | `LiveDisk` | `DiskIsStaged` fails |
| `sameAttachment`: a volume comes back under the attachment that was let go | live disk design | `LiveDisk` | `Settles` fails |
| `noRepeat`: a lost `AttachVolume` is not sent again | live disk design | `LiveDisk` | `Settles` fails |
| `waitsForPlug`: a host that cannot send the guest yet waits, and does not refuse the move | live disk design | `LiveDisk` | `Settles` fails |
| `migrateUncompared`: the host does not compare the guest's disks with those that the target has | [af] §4.22, `disksDiffer` | `LiveDisk` | `KeepsItsDisks` fails |
| `migrateWhileOpen`: the guest is sent while an `AttachVolume` has no known outcome | live disk design | `LiveDisk` | `KeepsItsDisks` fails |
| `plugWhileMigrating`: a disk is plugged while a move is on record | live disk design | `LiveDisk` | passes (note N9; not in `make models-mutations`) |
| `nextBeforeReleased`: the volume is given on before the last host let go of it | contracts 13.15 | `LiveDisk` | `OneWriter` fails |
| `fenceWhatIsPlugged`: a Fence covers only a disk that the guest has | live disk design | `LiveDiskEnds` | `OneWriter` fails |
| `fenceWhatIsNamed`: a Fence covers only a disk that the instance still names | live disk design | `LiveDiskEnds` | `OneWriter` fails |
| `detachByName`: while an `Unstage` fails, the host unplugs whatever has the name of the disk, which may be the next one | live disk design; core before the plug was built | `LiveDiskSwap` | `NamedStays` fails |
| `plugWhileTaken`: a disk is plugged before the `DetachVolume` of the one that had its name was answered | live disk design | `LiveDiskSwap` | passes (note N9; not in `make models-mutations`) |
| `retryFlush`: a failed flush is repeated and the second answer believed | R4 | `HandoffSigned` | `NoLostAck` fails |
| `releaseBlocks`: the release blocklists the client it released (today's `Unpublish`) | plan 10.20 | `HandoffSignedClean`, `Release` | `ZeroExclusions` fails |
| `grantBeforeCommit`: the target is granted on the statement, without central's commit | [af] §4.24 | `HandoffSignedClean` | `MilestoneOrder` fails |
| `liftOnAnySign` / `liftWithoutSign`: an entry is lifted on another attachment's statement, or on none | [af] §4.25 | `HandoffSigned` / `ReleaseFaults` | `OnlyAuthorizedWriter`, `OnlyHolderWrites` fail |
| `skipVerify`, `noRevoke`, `incarnationIsEvidence`, `partialResume` on the deadline's Fence | as above | `HandoffSigned`, `HandoffSignedTwoSmall` | as above |
| `noTombstone`: the release leaves no tombstone | design 3.1 | `Release` | `DoneIsFinal` fails |
| `signBesideStage`: the plugin signs while a Stage of the attachment is in progress | R5 | `Release` | `OnlyHolderWrites` fails |
| `letGoInUse`: a late request to let go is obeyed while the guest runs on the attachment | R6 | `Release` | `GuestHasDisk` fails |
| `rebootSignsClean`: after a reboot an attachment that was mapped is reported as never staged | R2 | `ReleaseFaults` | `OnlyHolderWrites` fails |
| `rebindUnchecked`, `rebindAnyRevision`, `rebindUnsure`: a newer binding revision is authorized without a statement, on one about another revision, or on one that says "unsure" | contracts 13.12, 1 | `ReleaseRecordSmall` | `WriterOnRecord` fails |
| `forgetSuperseded`: a later `Publish` drops the holder it superseded from the record | contracts 13.12, 5 | `ReleaseRecordSmall` | `WriterOnRecord` fails |
| `authorizeUnchecked`, `promoteUnchecked`: an ACTIVE holder is authorized, or a target promoted, beside an earlier holder | contracts 13.12, 5; 13.5 | `ReleaseRecordSmall` | `OneWriter` fails |
| `endUnchecked`: the release of a base grant ends its range over a holder in it | contracts 13.12, 4 | `ReleaseRecordSmall` | `WriterOnRecord` fails |
| `endLeavesNoMark`: the end of a range leaves no mark, so that a delayed `Publish` in it is taken | contracts 13.12, 4 | `ReleaseRecordSmall` | `EndedStays` fails |
| `releaseRaised`: a target whose promotion began and stopped is released without its host's word | contracts 13.12, 1 | `ReleaseRecordSmall` | `WriterOnRecord` fails |
| `nextBeforeDone`: central makes the next epoch before the release is answered | design 3.1 | `Release` | `WaitsVisibly` fails |
| `nBeforeTheUsersEnd`: N is read while the user may still get tickets | T1 | `TicketRuleOneHarm` | `NoLateWrite` fails |
| `ticketsLive`: the monitors' secrets are not waited for | T1 | `TicketRuleOneHarm` | `NoLateWrite` fails |
| `oneSoonEnough`: the pass begins one secret too soon | T2 | `TicketRuleOneHarm` | `NoLateWrite` fails |
| `oldKey`: a pass takes the key that it finds, not one of its own | T4 | `TicketRuleOneHarm` | `NoLateWrite` fails (a monitor that lags takes the login) |
| `refusalIgnored`: an OSD that refuses the new ticket counts as done | T2 | `TicketRuleOneHarm` | `NoLateWrite` fails |
| `strayCounts`: an OSD takes secrets from a session that is over | T2 | `TicketRuleOneHarm` | `NoLateWrite` fails |
| `monitorLags`: a monitor without a lease gives an OSD secrets | T2 | `TicketRuleOneHarm` | `NoLateWrite` fails |
| `connectionsStay`: they are not looked for | T1 | `TicketRuleOneHarm` | `NoLateWrite` fails |
| `byAddress`: they are looked for by the address, not by the user | T3 | `TicketRuleOneHarm` | `NoLateWrite` fails |
| `downLeftOut`: an OSD that is marked down is not asked | T1 | `TicketRuleOneHarm` | `NoLateWrite` fails |
| `silenceIsConsent`: one that does not answer counts as done | T1 | `TicketRuleOneHarm` | `NoLateWrite` fails |
| `oneForAll`: what is shown for one obligation ends all of the entry | T1 | `TicketRuleSharedHarm` | `NoLateWrite` fails |
| `removedAgain`: an answered removal takes effect once more, after another attachment with the same address was fenced | R8 | `TicketRuleSharedHarm` | `NoLateWrite` fails (what rests on the address: see the limits) |
| `userLast`: the obligation goes before the user that the Fence kept | T5 | `TicketRuleOne` | `NoUserLeft` fails |
| `givenAgain`: a user that an obligation names gets rights again | T6 | `TicketRuleCallsHarm` | `NoLateWrite` fails |
| `askedFirst`: the call looks for an obligation before it writes "raise" | T6 | `TicketRuleCallsHarm` | `NoLateWrite` holds (not in `make models-mutations`): the write of "raise" is refused to a call that lost the lock |
| `askedFirstNoLock`: the same, and that write is not refused either | T6 | `TicketRuleCallsHarm` | `NoLateWrite` fails |
| `raiseNotSeen`: the Fence keeps the user although a call may still give it rights | T6 | `TicketRuleCallsHarm` | `NoLateWrite` fails |
| `lockNotSeen`: the Fence ends the user without a look at whether it still has the lock | T6 | `TicketRuleCallsHarm` | `NoLateWrite` fails |
| `purgedAsked`: an OSD that was purged is still waited for | - | `TicketRuleLive` | `Goes` fails |
| `nKept`: N stays although the numbers began anew | - | `TicketRuleRestart` | `NotOfBefore` fails. `Goes` holds, as it counts only an N that the model's secrets can still leave behind |
| `beforeReadBack`: a binding is over once its entry is on record | R8 | `ByBinding` | `OneWriter` fails |
| `staleRevision`: an older revision replaces a newer one | contracts 13.12 | `ByBinding` | `OneWriter` fails |
| `perAttachment`: a rebind does not end the binding before | R8 | `ByBinding` | `OneWriter` fails |
| `overWithoutEntry`: `GENERATION_OVER` ends a binding without an entry | R8 | `ByBinding` | `OneWriter` fails (requests of the dead client still arrive) |
| `generationNotCompared`: the same revision for the next boot of the host is taken for the same binding | R7 | `ByBinding` | `OneBoot` fails: a restored cell gives the next boot a revision it used before, the plugin has lost its record, and the client of this boot has the address of the dead one, whose requests still arrive |
| `stageAnyBoot`: a host stages what was bound to an earlier boot | R7 | `ByBinding` | `OneBoot` fails |
| `grantBeforeRecord`: a credential goes out before its binding is on record, and the call dies in between | R8 | `ByBinding` | `OneWriter` fails |
| `unnamedClient`: a client does not state its address | R8 | `ByBinding` | `OneWriter` fails |
| `reuseAddress`: the bindings of a volume have one address | R8 | `ByBinding` | `OnlyItsOwn` fails (the end of one cuts off the next) |
| `lostWithoutMarker`: Lost admitted on the Lease resourceVersion, without the marker (the rule before B7.4b.17) | [af] §4.21 "Lost serialized on the Lease" | `HostLostSkew` | `LostSerialized` fails (a renewal commits between admission and the Host write) |
| `renewMarked`: renewals (and a restarted session) of a marked Lease admitted | the same, step 2 | `HostLostSkew` | `LostSerialized` fails |
| `restartRemarks`: the next leader marks a marked Lease again instead of completing it | the same, completion by the next leader | `HostLost` | liveness (`DeadHostDeclaredLost`) fails: the second marker write is refused forever |
| `blindHostWrites`: the hostwatch writes Lost or the clearing without the version of the Host it decided on | contracts 13.17 | `HostLost` | `LostSerialized` fails (the late Lost of a deposed leader lands on a host that is back) |
| `leaseFirst`: the marker goes from the Lease before Lost goes from the Host | contracts 13.17 | `HostLost` | `LostStaysLost` fails |
| `completesReturned`: the next leader completes a declaration although the host returned from it | contracts 13.17 | `HostLost` | `LostSerialized` fails |
| `onlyTheFence`: a run closed for the loss is over only by its Fence, not by the word of a host that is back | proposal, "To close first", 1 | `HostLostRun` | liveness (`GoesOn`) fails: the host is back and let go, so nobody makes the Fence, and the Machine never goes on |
| `tellsAfterFence`: the host is told to let go only once the Fence is done (the rule until then) | the same | `HostLostOpenFence` | liveness (`ClosedGoes`) fails: the Fence stays open, and a host that is back keeps the guest |
| `heldKeeps`: the copy of a closed run stays while its Machine is held | proposal, "To close first", 2 | `HostLostRun` | liveness (`ClosedGoes`) fails: a returned host keeps a guest on a dead disk |
| `returnIsRelease`: a host that is back counts as one that let go | the same | `HostLostRun` | `OneRun` fails |
| `returnDropsAll`: a returned host drops every copy (the rule until then) | the same, "Core" | `HostLostRun` | `KeepsTheRest` fails |
| `workFirst`: a returned host takes new work before it let go of the copies that its cell knows to be over | the same, "Added at the approval" | `HostLostRun` | `WorkWaits` fails |
| `resolveWithoutGuarantee`, `releaseWithoutGuarantee`: a repeat, or a detach, resolves the entry without the provider's promise | [af] §4.19 | `MCJournalResolutionNoPromise` | `NoUnaccountedDevice` fails |
| `listedWithoutGuarantee`: a list that shows the attachment resolves the entry without the provider's promise | [af] §4.19 | `MCJournalResolutionNoPromise` | `NoUnaccountedDevice` fails: the attachment is released, then a copy of the call arrives |
| `listedCloses`: the list closes the entry too, which stays open until its release | the same | `MCJournalResolution` | `NoUnaccountedDevice` fails |
| `noTombstone`: the provider promises safe retry and keeps no tombstone | identity.proto `safe-retry` | `MCJournalResolution` | `NoUnaccountedDevice` fails |
| `rebootResolves`: the reboot alone settles an uncertain attach | contracts 13.17 | `MCJournalResolutionNoPromise` | `NoUnaccountedDevice` fails (the plugin takes up a call that it kept on disk) |
| `resumesAfterRelease`: a plugin takes up a kept call after it answered the release in the new boot, or a runtime a create that it kept on disk past the delete | contracts 13.17 | `MCJournalResolutionNoPromise`, `MCJournalResolutionMachine` | `NoUnaccountedDevice` fails |
| `notFoundBarsNothing`: a delete that finds no machine does not bar the id | machine.proto `DeleteMachine`, contracts 13.17 | `MCJournalResolutionMachine` | `NoUnaccountedDevice` fails (the create arrives after it) |
| `lateCallOutlivesProcess`: a create that timed out reaches the runtime's next process | machine.proto `DeleteMachine` | `MCJournalResolutionMachine` | `NoUnaccountedDevice` fails: a bar in memory is not enough then |
| `deletesBeforeTheCallEnds`, `lostAnswerResolves`: the computelet deletes while its create still waits, or takes a delete without an answer for one | contracts 13.17 | `MCJournalResolutionMachine` | `NoUnaccountedDevice` fails |
| `repeatRecordsNothing`: the repeat of an answered attach has no intent on record | [af] §4.19 "Idempotence" | `MCJournalRepeat` | `NoUnaccountedDevice` fails: the computelet crashes during the repeat, whose copy arrives after the release. Safe where the provider promises safe retry, and for a machine, whose delete bars its id |
| `answeredReplacesUncertain`: an answered entry replaces one without an answer | [af] §4.19 "Retention" | `MCJournalRepeat` | `NoUnaccountedDevice` fails |
| `replacesBeforeAnswer`: the older entry goes once the repeat is begun, not once it is answered | contracts 13.17.13 | `MCJournalRepeat` | `AnswerRemembered` fails: the journal no longer knows that the plugin had made the attachment |
| `replacesInMemoryOnly`: the older entry leaves the memory, and the file only at a later compaction | [af] §4.19 "Retention" | `MCJournalRepeat` | `ReleasedStaysClosed` fails: a release closes only the newer entry, and after a crash the older one is open again |
| `exceptionIgnoresAllocation`, `exceptionIgnoresForeign`: the gate's exact-repeat exception skips the allocation check, or the foreign evidence | [af] §4.17 | `MCJournalResolution`, `MCJournalResolutionMachinePromise` | `NoActivationWithoutAllocation`, `NoBypassWithForeign` fail |
| `holdsVMAlone`: a call without an answer never holds the host, also if it may make a machine, or bring an attachment whose allocation is released | [af] §4.17 | `MCJournalResolutionNoPromise`, `MCJournalResolutionMachine` | `UncountedHoldsHost` fails |
| `dropIgnoresNonce`, `dropAll`: a reason drops on a stale snapshot, or every reason drops when one is satisfied | [af] §4.17 | `MCJournalResolution` | `ReasonsLeaveOnFreshEvidence` fails |
| `ignoresGeneration`: the runtime promises safe retry and applies a lower generation | machine.proto `UpdatePowerRequest` | `PowerOrder` | `ResolvedIsHarmless` fails |
| `startsEnded`: the runtime starts a TERMINATED machine again. Both runtimes refuse it; no text of machine.proto says so | the code | `PowerOrder` | `ResolvedIsHarmless` fails: the guest shut itself down |
| `listedOff`: a list resolves a power-on whose machine is off | [af] §4.19 | `PowerOrder` | `ResolvedWasApplied` fails |
| `givenLate`: a list resolves a power-on that was given up after it was asked for | the same | `PowerOrder` | `ResolvedWasApplied` fails |
| `listedAll`: a list that shows the machine on resolves each of two open power-ons | the same | `PowerOrder` | `ResolvedWasApplied` fails: a late "off" stops the guest, and the second power-on, no longer open, starts it again |
| `lostOffResolves`: a power-off without an answer resolves the open power-ons | the same | `PowerOrder` | `ResolvedIsHarmless` fails |
| `unfenceLowers`: `Unfence` lowers the watermark | M5 plan, rule 1 | `Delegation` | `RevokedNoAccess` fails |
| `neverRecorded`: `Unfence` lowers the watermark of a subject whose delegation was never recorded, and a Fence records nothing there (rules 1 and 2 both removed) | rules 1, 2 | `Delegation` | `RevokedNoAccess` fails; with either rule back it passes (`Delegation*Only`) |
| `delegateBesideHolder`: `Delegate` accepted beside a live holder | rule 3 | `DelegationRestoreSmall` | `ActiveAlone` fails (`OneHolder`: `DelegationAsWrittenRestore`) |
| `recordCollected`: the ended record of a gone Machine is collected, then a delayed `Delegate` | rule 4 | `Delegation` | `RevokedNoAccess` fails |
| `notFoundIsDone`: a Fence or release of an unknown subject answers "done" and writes nothing | rule 5 | `Delegation` | `RevokedNoAccess` fails |
| `noFreeze`: the cell's Fence is built from a read of the record, which stays open | rule 6.2 | `DelegationVolume` | `PastIsFenced` fails |
| `grantBeforeRecord`: an execution's grant is created before its subject is recorded | rule 6.1 | `DelegationVolume` | `PastIsFenced` fails |
| `addAfterFreeze`: a subject is recorded after the freeze | rule 6.2 | `DelegationVolume` | `PastIsFenced` fails |
| `unrecordBeforeRelease`: a subject leaves the cell's record before its release at the backend | rule 6, contracts 2.5 | `DelegationVolume` | `PastIsFenced` fails |
| `fenceOwnGrants`: no record; the Fence names the execution's own grants, and the advance re-reads them | rule 6.3 | `DelegationVolume`; `DelegationVolumeRecordOnly` | `PastIsFenced` fails; without rule 8 `OneHolder` fails (D4) |
| `fenceBaseGrants`: no record; the Fence names every base grant copy read live | rule 6.3 | the same two | the same (D4) |
| `addUnrecorded`: central creates a base grant that the assignment does not record | rule 6.1 | `DelegationVolumeTwo` | `ReplacementAfterRevocation` fails (D5) |
| `addAfterRevoking`: the assignment records a subject after `Revoking` began | rule 6.2 | `DelegationVolumeTwo` | `ReplacementAfterRevocation` fails |
| `unrecordBeforeCentralRelease`: a removed volume leaves the assignment's record before its base grant is released | rule 6, contracts 2.5 | `DelegationVolumeTwo` | `ReplacementAfterRevocation` fails |
| `fenceFirstRange`: central's Fence ends the range that the assignment began with, and not that of the volume or interface that came back | 3A | `DelegationVolumeAgainTwo`, `DelegationInterfaceAgainTwo` | `ReplacementAfterRevocation` fails |
| `answerOfFirstRange`: a late answer to the release of the first range takes the volume or interface that came back off the record | contracts 2.5 | `DelegationVolumeAgainTwo`, `DelegationInterfaceAgainTwo` | `ReplacementAfterRevocation` fails |
| `fenceBelowEnd`: central's Fence below the end of the active delegation accepted | 3A, rule 7 | `DelegationRestoreSmall` | `HolderIsDelegate` fails |
| rule 8 removed (a configuration, not a mutation) | rule 8 | `DelegationCellForgets` | `OneHolder` fails (D8) |
| `inUseIgnored`: the cell does not fence an epoch whose grant is `IN_USE` | rule 8 | `DelegationCellForgetsLive` | liveness (`RestoredCellRecovers`) fails |
| rule 9, rule 10 removed (configurations, not mutations) | rules 9, 10 | `SubjectRecordNoSweep`, `SubjectRecordFrozenEntry` | liveness (`OrphanGoes`, `RecordEmpties`) fails (D9, D10) |
| `grantsEarly`: a reservation is made with its grants | plan, section 10 | `PlannedMove`, `PlannedMoveCell` | `OneWriter` fails |
| `stopBeforePlaced`: the old run is stopped before the next one is placed | section 10 | `PlannedMove` | `OldRunsUntilPlaced` fails |
| `leftBehind`: a rollback ends before its reservation is gone | section 10 | `PlannedMove`, `PlannedMoveCell` | `NothingLeftBehind` fails |
| `deleteForgetsNext`: the deletion of a Machine takes only its current instance | section 10 | `PlannedMove` | liveness (`Settles`) fails |
| `advanceOntoLost`: the advance does not look at the host of the reservation | section 10 | `PlannedMove` | `NoGrantOntoLost` fails |
| `waitsForReservation`: the release waits until every instance of the Machine is gone, as it does today | section 10 | `PlannedMove` | liveness (`Settles`) fails |
| `placelessHoldsSlot`: an attempt whose next run has no place any more waits for one | section 10 | `PlannedMove` | liveness (`Settles`) fails |
| `pausedNeedsPlace`: a guest that stands still is held to the same rule as one that runs | section 10 | `PlannedMovePaused` | liveness (`AllRun`) fails |
| `lendsEarly`: the next loan is made while the old one is ending | section 10 | `PlannedMoveCells` | `LentOnce` fails |
| `stopBeforePlaced`: the VM is stopped before another cell has a place for it | section 10 | `PlannedMoveCells` | `StoppedOnlyForAPlace` fails |
| `countsTwice`: the first run of the new loan needs room beside the reservation | section 10 | `PlannedMoveCells` | `RoomHolds` fails |
| `leftBehind`: the reservation stays once the first run has its place | section 10 | `PlannedMoveCells` | liveness (`Settles`) fails |
| `roomGoesFirst`: the reservation goes when the next loan is made | section 10 | `PlannedMoveCellsRoom` | liveness (`Runs`) fails: another Machine takes the room, and the VM stays down |
| `grantsBeforeRecord`: the target gets its grants before the cell's record names its epoch | section 10, live inside a cell | `CellLive` | `RecordReaches` fails: a call may still arrive for an epoch that the cell doesn't know of |
| `endsOnSilence`: a rollback ends without the word of the source's host | section 10 | `CellLive` | liveness (`Settles`) fails: the guest had left, and its target is gone |
| `reusesEpoch`: the next attempt takes the epoch of the one that failed | section 10 | `CellLive` | liveness (`Settles`) fails: the backend refuses it for good |
| `promotesOverHolder`: the target is promoted while the source still holds the disk | section 10 | `CellLive` | `OneWriter` fails |
| `advancesUnsaid`: the cell switches over without the word that the guest left | section 10 | `CellLive` | `OneGuest` fails |
| `noNote`: the old cell sends the guest without giving up first | plan, section 10 | `HandoverMany` | `OnlyTheResponsibleStarts` fails |
| `noteAfterSend`: it gives up only after the guest was sent | section 10 | `HandoverMany` | `OnlyTheResponsibleStarts` fails |
| `takeWhileHeld`: the new cell is promoted while a run of the old one holds the disk | section 10 | `HandoverMany` | `OneWriter` fails |
| `backWithoutWord`: the old cell takes the VM back without the source's word | section 10 | `HandoverMany` | `OnlyTheResponsibleStarts` fails |
| `backAfterLeft`: it takes the VM back after it said that the guest left | section 10 | `HandoverMany` | `OneResponsible` fails |
| `stayedThoughTold`: the old cell says that the guest stayed, without a word of its host, although that host was told to send it | section 10 | `HandoverMany` | `OnlyTheResponsibleStarts` fails: the guest had arrived |
| `orderOutlivesRun`: an order that comes late reaches the next run of the VM in the old cell | section 10 | `HandoverMany` | `OnlyTheResponsibleStarts` fails: that run is sent, and the old cell knows nothing of it |
| `decideWithoutWord`: central decides while the old cell may still go on | section 10 | `HandoverMany` | `SparesTheLiving` fails |
| `decideBlind`: central's decision ends the new cell's valid loan too | section 10 | `HandoverMany` | `SparesTheLiving` fails |
| `preparedStays`: central's decision ends only the old loan | section 10 | `HandoverMany` | `AllOrNothing` fails |
| `anyDiskFirst`: the new cell promotes the disks in any order | section 10 | `HandoverMany` | `OnlyTheResponsibleStarts` fails |
| `decidingDiskFirst`: the old cell lets go of the deciding disk first | section 10 | `HandoverMany` | `AllOrNothing` fails |
| `centralStep`: the promotion ends the old loan, and central makes the new one valid later | section 10 | `HandoverCentralAway` | liveness (`EndsWithoutCentral`) fails |
| `resumeEarly`: the guest runs before every disk is promoted | section 10 | `HandoverMany` | `OnlyTheResponsibleStarts` fails |
| `ownBeforeAnswer`: the new cell notes that it is responsible before the backend answered | section 10 | `HandoverMany` | `OneResponsible` fails |
| `giveUpUnrecorded`: central gives an attempt up without that keeping it from giving the order later | section 10 | `HandoverMany` | `SparesTheLiving` fails: the release ends the loan of a new cell that took over |
| `giveUpOldRead`: central gives an attempt up by an old read, from before the order | section 10 | `HandoverMany` | `SparesTheLiving` fails, the same way. With backends that refuse it (`HandoverRefused`) nothing fails |
| `fencePrepared`: the loss of the new cell is answered by a Fence although its loan is only prepared | section 10 | `HandoverMany` | `SparesTheLiving` fails: the Fence ends the old cell's loan as well |
| `targetSaysNothing`: the guest's process ends in the new cell before the promotion, and the cell doesn't say so | section 10 | `Handover` | liveness (`Ends`) fails: nobody ever decides |
| `targetNotCutOff`: the host of the new cell is lost before the takeover, and the cell waits for it instead of cutting it off | section 10 | `HandoverTargetHost` | liveness (`Ends`) fails: central never starts the VM anew |
| `outIsFinal`: the new cell said that it has no guest, and stays with that although a promotion of its own came late | section 10 | `Handover` | liveness (`Ends`) fails: nobody is responsible |
| `notWithdrawn`: the loan of an attempt that failed stays prepared | section 10 | `Handover` | liveness (`NothingLeft`) fails |
| `latePrepare`: a backend takes a loan again whose attempt is over | section 10 | `HandoverMany` | `SparesTheLiving` fails: the release of the attempt that is over ends the loan of a VM that runs |
| `anyLoanPromotes`: a promotion is taken for another loan than the one it names | section 10 | `HandoverMany` | `SparesTheLiving` fails, the same way |
| `deletedStartsAnew`: central starts a Machine anew that is to go | section 10 | `HandoverMany` | `OnlyTheResponsibleStarts` fails |
| `dropByName`: "the entry's grant" is matched by name | rule 11 | `SubjectRecordCentral`, `SubjectRecordCell` | `HolderRecorded` fails |
| `cellAgentOverwrites`: the cell agent writes the phase with the whole status it once read | rule 12 | `SubjectRecordCell` | `HolderRecorded` fails |
| `oldRangeIsStale`: a cell's release or Fence below the base of its own active delegation is `STALE_EPOCH` | rule 13 | `CellAnswers` | `AnswerEndsIt` fails (D11) |
| rule 14 removed (configurations, not mutations): a cell calls before its delegation was accepted, and takes `DELEGATED_TO_ANOTHER`, or `NOT_DELEGATED`, as done | rule 14 | `CellAnswersEarly`, `CellAnswersNotDelegated` | `DoneIsExcluded` fails |
| `releaseEndsNewerRange`: a delayed release of a volume's old range ends its newer range under the same assignment (the earlier wording) | contracts 1.2 | `CellAnswers` | `NewerRangeStands` fails |
| `endedGoesFirst`: a cell's call is judged by the ended prepared range of its assignment, though a new one is active | contracts 1.2 | `CellAnswers` | `DoneIsExcluded` fails: a release is taken as done and not recorded |
| `neverAsks`: the record of a Machine that is gone is dropped, and nobody asks central about it | contracts 1.2, networks | `CellAnswersGoneSmall` | `AnswerEndsIt` fails: a late call is told `NOT_DELEGATED` |
| `asksWithoutRecordOnly`: central is asked only where there is no record | the same | `CellAnswersGoneSmall` | `DroppedIsOver` fails: another late call made a record without a delegation, and the late `Delegate` is accepted unasked |
| `dropsActive`, `dropsPrepared`: the record goes though a delegation on it stands | the same | `CellAnswersGoneSmall` | `NewerRangeStands`, `DropsOnlyWhatIsOver` fail |
| `dropsWhileAsked`: the record goes while a question about it is open | the same | `CellAnswersGoneSmall` | `DroppedIsOver` fails: the `Delegate` goes on with an answer from before the drop |
| `noTombstone`: a release of an attachment (or a range) that the backend never saw records nothing | contracts 1.2 | `SubjectRecordCentral`, `SubjectRecordCell` | `HolderRecorded` fails |
| `dropWhenAbsent`: an entry goes because its grant does not exist | contracts 2.5 | the same two | `HolderRecorded` fails |
| `finalizerLate`: the library adds the provider's finalizer, not the create | contracts 2.2 | the same two | `HolderRecorded` fails |
| `dropUnconditional`: a deposed controller's removal of an entry lands without its resourceVersion | contracts 2.1 | the same two | `HolderRecorded` fails |
| `releaseNoWatermark`: a base-grant release ends the delegation and raises no watermark | 10.4 | `Delegation` | `RevokedNoAccess` fails |
| `releaseIgnoresIdentity`: a release ends whatever delegation is active | contracts 1.2 | `DelegationRestoreSmall` | `HolderIsDelegate` fails |
| `releaseAnswersBlindly`: a release that is newer than, or overlaps, another active delegation answers OK and records nothing | contracts 1.2 | `DelegationRogueRestore` | `RevokedNoAccess` fails (D3) |
| `secondDelegate`: a second `Delegate` accepted while one is active | 3A | `DelegationRestoreSmall` | `AcceptedDisjoint` fails |
| `delayedDelegate`: a `Delegate` at or below the watermark accepted | 3A | `Delegation` | `RevokedNoAccess` fails |
| `centralPastDelegation`: central's own `Publish` accepted under an active delegation | contracts 1.2 | `DelegationRestoreSmall` | `ActiveAlone` fails |
| `noRecordAccepted`, `cellIgnored`, `rangeIgnored`: a cell's call accepted without a record, from another cell, outside the range | contracts 1.2 | `DelegationRogue` | `HolderIsDelegate` fails |
| `nextEpochIgnoresRange`: the next epoch is the last one plus 1 | 3A | `Delegation` | `IssuedDisjoint` fails |
| `startBeforeAll`: an execution starts before every backend accepted | 10.2 | `Delegation` | `StartNeedsAll` fails |
| `replaceBeforeAll`: a replacement is issued after one backend revoked | 10.3 | `Delegation` | `ReplacementAfterRevocation` fails |
| `fenceOnlyAcked`: a partial delegation is revoked only where central saw it accepted | 10.3 | `Delegation` | `ReplacementAfterRevocation` fails |
| `localMoveBeforeAll`: the cell advances after one backend's Fence | section 4 | `Delegation` | `PastIsFenced` fails |
| `lateWriteUnconditional`: a cell's late epoch or binding is written over whatever is there | section 4 | `DelegationLateWrite` | `CellEpochRises` fails |
| `lateActivate`: central's late `Active` is written over `Revoking` | 10.3 | `DelegationLateWrite` | `RevokingNeverReopens` fails |
| `machineEpochForVolume`: a cell's Fence uses `N + k` for the volume in place of `v + k` | 3A | `DelegationLocalLive` | liveness (`LocalRecoveryCompletes`) fails: the backend refuses an epoch outside the range, so the cell is stuck, not unsafe |
| `FenceMode = "expiry"` / `"renew"` (a constant, not a mutation) | [af] §4.25 release on evidence | `WriterHandoffExpiry`, `WriterHandoffRenew` | `WriterAuthority` fails (in the quick set as fixtures) |

Without the rogue writer, `bindIgnoresEntry` and `reserveIgnoresCapacity` pass
too: an honest scheduler never sends such a write, and the record CAS stops
the races. Those checks are what make admission universal ([af] §4.18).

## The fixes as modelled

`Migration.tla` has one switch per approved fix ([af] §4.22) and one for
Stage 4. The pre-fix configurations (`MCMigration*`, the `Scn*` without
`Fixed`) model the code and design as they were; `MigrationFixed*` and
`Scn*Fixed` turn the fixes on.

- **`FixM1`, `CompletionPending`.** An open `Promote` of an assignment whose
  epoch central has committed, on the current incarnation, not deleted or
  lost, is not reported as unresolved: it does not quarantine the host by
  itself. Every independent restriction still blocks the next `Promote`: the
  gate (`Permitted`) still needs no inventory quarantine (a foreign machine,
  `restorePending`), the current incarnation, the committed epoch and an
  unsuperseded assignment.
- **`FixM2`, paused receive in rewrite mode.** The relay rewrites Complete
  into `CompletePaused`; the target provider persists `ReceivedPaused`, then
  acknowledges; the source exits on the acknowledgement. The point of no
  return is unchanged: Complete forwarded (the source frozen for good), then
  the source's success, then central's epoch advance. Promotion is split:
  - `IssuePromote`: the computelet's gate passes, the journal records the
    intent, the call is sent;
  - `ApplyPromote`: the runtime persists `PromotionPending`;
  - `Resume`: `vm.resume`;
  - `Observe`: the runtime sees the guest running, persists `Promoted`,
    answers.

  A quarantine, an incarnation change or a loss of authority can happen
  between any two of these steps. The runtime answers a `Promote` from its
  durable state: `Promoted` → success without a second resume;
  `PromotionPending` with the guest running → observe, persist, success
  (CH's `vm.resume` is not idempotent, so it is not called again); no VMM →
  `lost`, never success. An ordinary power-on of a received copy is refused,
  and a provider restart neither resumes nor forgets the state (both are
  mutations). `CloseLost` and `ReportLoss`: a copy without a VMM is reported
  as an execution-state loss, the open `Promote` is closed as a definite
  failure, and the loss is a recovery trigger.
- **`FixM3`, attempts and durable cancellation.** Each attempt (A, B) is its
  own identity: in the model, the attempt ID bound to the Machine, source
  epoch 1 and the attempt's target endpoint. The source provider keeps a
  durable state per attempt (`Unknown`, `Running`, `CancelRequested`,
  `Cancelled`, `Succeeded`, `Failed`). `CancelMigration` names the attempt,
  runs under the machine's lock (serialized with start and with Forward), and
  persists before it answers. A cancel of an unknown attempt writes a
  tombstone, and a later `Migrate` of it is refused. Central rolls back only on
  `Cancelled` or a definitive pre-transfer `Failed`; it rolls forward on
  `Succeeded`, waits on `CancelRequested`, and holds on no answer.
- **`AuthorityEnvelope`** (Stage 4). The runtime refuses to resume unless the
  copy is permitted at that moment. It is checked in the `Resume` step itself:
  a check at `ApplyPromote` only would leave the window between persisting
  `PromotionPending` and the resume open (finding M6).

## Findings

### Design bugs (all approved fixes now modelled)

#### M1. An uncertain `Promote` deadlocks a committed migration (liveness)

[af] §4.19 made an unanswered `Promote` `Uncertain`; the inventory quarantines
the destination `UnresolvedOperations`, and §4.8 then refuses every gated
operation, including the `Promote` that alone would resolve it.

Trace (`MCMigrationLive`, `CommittedDestinationExecutes`): `Prepare`,
`ReportTargetReady`, `HandOff`, `DeliverHandOff`, `SrcCallMigrate`, the
provider starts, `Forward`, `CompleteArrives`, `OkArrives`, the source reports
`Succeeded`, `SwitchOver`, `Advance`, `RoleExecution`, `PruneSource`,
`DeleteSourceMachine`, `PromoteNV`, `IssuePromote`, `ApplyPromote`,
`LosePromoteResp`, `PromoteTimeout`, `Requarantine`, then stuttering.

**Fix** ([af] §4.22.3): `CompletionPending` (`FixM1`). `MigrationFixed`,
`ScnResumeRespLostFixed` pass.

#### M2. The `Promote` gate did not gate execution on Cloud Hypervisor

On receive-finished the CH target runs the guest (`pkg/runtime/migrate_target.go`
`recordReceive`); `MachineRuntime.Promote` only flips the record to `ACTIVE`.

Trace (`MCMigrationQuar`, `StartsOnlyViaIssuedPromote`): `Prepare`,
`ReportTargetReady`, `HandOff`, `DeliverHandOff`, `SrcCallMigrate`, the
provider starts, `Forward`, `CompleteArrives`: the guest runs on the target
with no `Promote`, before central has committed.

**Fix** ([af] §4.22.2, decision "paused receive mode"): paused receive,
rewrite mode (`FixM2`). `MigrationFixed`, `MigrationFixedPaused` pass,
including `StartsOnlyViaIssuedPromote`.

#### M3. A late `Migrate` can transfer the guest after the rollback (existing code)

`answerWithdrawn` reported `Cancelled` (`NotStartedMessage`) when the machine
showed no migration; a `Migrate` whose answer was lost could still run.

Trace (`MCMigrationRBPreFix`, `NoTransferAfterRollback`): `Prepare`,
`ReportTargetReady`, `HandOff`, `DeliverHandOff`, `StartRollback`,
`SrcCallMigrate`, `SrcTimeoutEarly`, `WithdrawNamed`, `SrcWithdraw` (no
migration shown: `Cancelled`), `OutcomeNone`, `DeleteTarget`, the provider
runs the old `Migrate`, `WithdrawPlain`, `Forward`, `DeleteTargetMachine`,
`EndRolledBack`. The source is frozen for good after a "rolled back" attempt.

**Fix** ([af] §4.22.1): attempts, durable tombstones, positive evidence
(`FixM3`). `MigrationFixed`, `MigrationFixedTwo` pass. **Built** (the M3 early fix,
core `0bbc2c6`..`1359b39`): `MCMigrationRB` turns `FixM3` on and passes;
`MCMigrationRBPreFix` keeps the counterexample.

#### M4. A dead destination VMM is reported as a successful promotion (new)

Before the fix, CH's `Promote` succeeds when the runtime record is absent, and
nothing else reports a destination VMM that died after the receive (the
decision says not to assume the termination reconciler reaches it). The
migration ends `Succeeded`, `Promoted=True`, and the Machine has no guest and
no recovery.

Trace (`ScnDeathBeforePromote`, liveness `ScnDeathBeforePromote`): the usual
hand-off and transfer, `CompleteArrives`, `OkArrives`, `SrcReport`,
`SwitchOver`, `Advance`, `VmmDies` (death2), `PruneSource`,
`DeleteSourceMachine`, `RoleExecution`, `PromoteNV`, `IssuePromote`,
`ApplyPromote` (no VMM: success), `PromoteResp` (`Promoted`), `EndSucceeded`,
stuttering. `ScnDeathBeforeCommit` and `ScnDeathAfterResume` end the same way.

**Proposed fix (modelled in `FixM2`, part of the approved provider
promotion state):** "VMM absent" is answered `lost`; the computelet reports
the copy's execution state as lost (`ReportLoss`), which **central must treat
as a recovery trigger for the committed epoch** (in the model, `TgtTrigger`,
like a lost or replaced host; [af] §4.21's hostwatch does not cover a dead
VMM on a live host today), and closes the open `Promote` as a definite
failure (`CloseLost`). The three `ScnDeath*Fixed` configurations pass.

#### M5. The stranded-Complete procedure misses a target that died after the receive (new)

`docs/operations.md` resolves a stranded Complete by rolling forward when the
target received, and recovering when Complete never arrived. If Complete
arrived, the target's acknowledgement was lost, and the target VMM then died,
neither applies as written: roll-forward needs a live received target, and
Complete was not lost. The source stays frozen; central waits on the source's
`Running` (a cancel only gets `CancelRequested`, since the relay has forwarded
Complete), so the migration never ends.

**Proposed fix (modelled):** the procedure, and any automation of it, also
recovers when the target VMM is gone after a receive (`OperatorRecover`
covers `relay = fwd /\ (cmpl = lost \/ target died)`).
`ScnDeathBeforeCommitFixed` (with `lossOk`) passes with it. The roll-forward
evidence must be the live paused target, not the durable `ReceivedPaused`
marker alone (a marker without a VMM rolls forward to nothing; recovery then
follows via M4, which is safe but slower).

#### M6. The authority envelope must be checked at the resume (new, Stage 4)

With paused receive, a `Promote` passes through `PromotionPending` before the
resume. An envelope checked when the runtime accepts the `Promote` leaves a
window until `vm.resume`. The model checks it in the `Resume` step, which is
what Stage 4 must implement: the resume itself is conditional on authority
that is revoked before a restriction takes effect.

### Storage writer authority (`WriterHandoff.tla`)

The model follows [af] §4.24's mechanism. Each hop k has its own attachment
epoch, CephX user per volume and krbd client instance per volume;
blocklisting is per instance. A client has **effective write authority** when
it is mapped read-write, or has a write in flight, and is not blocklisted.
Its caps and the exclusive lock do not matter: krbd has no blocklist latch.
A delayed write lands unless its client is blocklisted when it arrives.

| Property | Meaning |
|---|---|
| `WriterAuthority` | ∀ v: at most one effective writer ([af] §4.24) |
| `OnlyAuthorizedWriter` | every effective writer is the one the provider's durable record names (stronger: also catches a single wrong writer) |
| `NoStaleWrite` | no write lands from a client that is not the authorized writer (delayed I/O, a reconnecting old client, a remapped instance) |
| `ExecutionAuthorized` | a running guest has execution ownership (central's epoch), the network identity, and every volume authorized to it, mapped rw and not fenced ([af] §4.24) |
| `MilestoneOrder` | central commits only after source success; a volume is granted only after the commit; the guest runs only with every volume granted |
| `BreachDetectable` | any breach of `WriterAuthority` shows in durable state: an owed fence entry is missing |
| `Completes` (liveness) | the hops complete and leave no stale map, fence entry, obligation, credential or authority (requirement 17) |

The four irreversible milestones are separate actions: `SourceSuccess`,
`Commit`, the per-volume handoff (`Intent`, `BlAdd`, `Verify`, `Revoke`,
`BreakLock`, `Grant`, then the node's `NodePromote`), and `RuntimePromote`.
No action passes two of them.

**Result.** With fences released on evidence only (`FenceMode = "evidence"`:
entries never lapse, are removed only on a verified unmap or a reboot, and
are re-established while their obligation stands), `WriterAuthority` and the
other properties hold under partitions and reconnects, delayed I/O, provider
downtime, host reboots, host reuse with a new incarnation and old-node
remaps, across A → B → C → A (`WriterHandoff`, `WriterHandoffTwoVolumes`).

#### S1. An expiring fence lets the old writer back (existing provider; the fixture)

Trace (`WriterHandoffExpiry`, `WriterAuthority`): `Stage`, `SourceSuccess`,
`Commit`, `Partition` (the old host h1), `Intent`, `BlAdd`, `BlApply`,
`Verify`, `Revoke`, `BreakLock`, `Grant`, `NodePromote`, `Expire`: the
partition outlasts the entry's derived duration; the old krbd client (still
mapped rw, its user deleted) has write authority again, next to the
destination's. On reconnect its delayed writes land.

Renewing entries while the provider is up does not fix it
(`WriterHandoffRenew`): `… Grant`, `ProviderDown`, `NodePromote`, `Expire`,
because a provider outage longer than the duration lets the entry lapse.
Only entries that never lapse, released on evidence, hold. This is [af]
§4.25's fix; both configurations stay in the quick set as counterexample
fixtures.

#### S2. An out-of-band blocklist removal is a breach no fence design prevents (precision)

Trace (`WriterHandoffOobBreach`, `WriterAuthority`): the handoff completes
(`… NodePromote`), then `OobRemove` of the old instance's entry while the old
client is still mapped (not yet retired, or partitioned). The old client has
write authority at once. What the fixed design does guarantee is
`BreachDetectable` (`WriterHandoffOob` passes): the durable obligation
shows the missing entry, the provider re-establishes it and reports the
incident (requirement 19). Under an expiring fence there is no obligation,
so the same breach is undetectable. [af] §4.24's "at every instant" should
say: "at every instant, unless an owed entry is removed out of band; such a
removal is detected and reported as a safety failure".

#### S3. A release can race a pending blocklist addition and leak the entry (new, minor)

Found while building the model: a release on evidence (here, a reboot of the
old host during the handoff) removed the obligation while the handoff's own
blocklist addition was still on its way. The addition then applied with no
obligation left, so nothing would ever remove it: a stale blocklist entry
(requirement 17), found as a `Completes` failure. **Fix (modelled):** release
an entry only after any pending addition of it has applied (`Release` needs
`j ∉ blq`), or have the provider serialize adds and removes per entry. The
same race shows that `Verify` must also accept the evidence that the old
client is gone: a release on that evidence may already have removed the
entry, and a verify that only reads the blocklist would then never pass.

### The signed handover, the release and the rejoin (M5 plan 10.20)

`WriterHandoff.tla` with `Handover = "signed"`, `AttachmentRelease.tla` and
`ByBinding.tla`. A statement ever signed may be shown at any time and again,
and a request ever sent may arrive at any time and again; nobody but the plugin
signs. `ReleaseRecord` has not been
completed since a target that never got the right to write is released without its
host's word (`NeverWrote`) and a `Promote` takes two steps (`Raise`). Before, it passed
with 126,240,708 states. New
properties:

| Property | Meaning |
|---|---|
| `NoLostAck` | no guest's memory goes on without a write that was acknowledged to it |
| `NoLostRequest` | no guest's memory goes on that waits for a request which only the source had |
| `ZeroExclusions` | in a planned move that succeeds no blocklist entry or obligation exists, not even for a moment |
| `ZeroUnlessDeadline`, `ZeroUnlessOperator` | an exclusion names a client whose deadline passed, or whom an operator fenced |
| `Completes`, `Ends`, `Deleted`, `Returns`, `Resumes`, `Rejoins` (liveness) | a move ends with nothing left behind; one that is stuck can be taken back; the guest goes on although no statement arrives; the host gets back to ready |
| `OnlyHolderWrites`, `DoneIsFinal`, `GuestHasDisk`, `WaitsVisibly` | the only client that can write is the recorded holder; an answered `Unpublish` stays true; a running guest has its disk; a waiting move keeps its old epoch |
| `OneWriter`, `WriterOnRecord`, `EndedStays` (`ReleaseRecord`) | whatever the callers do, one client at most can write, and it is the one of the epoch and revision on record; what ended stays ended |
| `NoOldWriter`, `ReadyCanWrite`, `IssuedUnfenced` | no client from before a Fence writes beside its replacement; a ready host has no entry left or on its way |
| `OnlyItsOwn` (`ByBinding`) | the end of a binding cuts off no other one of its volume |

**The order.** The source lets go as soon as its migration **success** is final;
it does not wait for central's commit (`Order = "afterSuccess"`, `HandoffSigned`).
From the success on the source never runs again (`Migration.tla`,
`SourceNeverResumedAfterPNR`), so nothing is given up. If the target dies before
the commit, the guest's memory is lost in either order; the Machine boots from
its disks on a new epoch (`TargetLoss`, `ColdStart`). The old attachment never
comes back. Grant still waits for the commit.

**The gate.** The target's host decides once whether the guest's memory goes on
(`Decide`; contracts 13.7, 13.15), after the provider answered the Promote of
every volume and before any plugin promotes, and writes the decision to its
journal first. It rests on facts that no longer change: how the last writer
ended, as the answer of the Promote says (`con`, written once at `Grant`), and
the runtime's word that it writes through (`Durable`). One volume that is
neither released by the source nor written through is enough for the disks. So
is one whose last writer is not the source (`NotTheSource`,
`unknownIsComplete`): it vouches for nothing, and the runtime's word is about the
source's writes alone (`durableExcusesUnknown`).

**A lost host ends a release or a deletion by a Fence.** `Lost` may come at any
point before the release is answered, and takes its place; the host is asked to
let go when it is back, and its statement lifts the entry. The point of no
return (the release on record at the cell) is no guard here: the model lets a move be
taken back until the release is answered, and asks the host to let go before the
guest has stopped, which is more than central does. A stale cache that expands
the epoch once more after that point is a late `publish`, `authorize` or `stage`,
which is in the model at any time.

**R1. Letting go before the success is wrong.** Trace (`HandoffSignedEarly`,
`ExecutionAuthorized`): `Stage`, `Freeze`, `Refuse`, `Flush`,
`Unmap`, `Cancel`: the migration fails, the
source's guest goes on, and its disk is taken away under it.

**R2. After a reboot the attachment's name must refuse it.** A plugin forgets with a
reboot what it refused to stage. Trace
(`HandoffSignedForgets`, `OnlyAuthorizedWriter`): `… Success`, `Commit`,
`Refuse`, `Flush`, `Unmap`, `Reboot`, `Remap`: nothing refuses any more, and a
late Stage maps the image again, before or after the statement is signed. krbd's exclusive lock still keeps the target from writing beside
it, so there are never two writers (`WriterAuthority` holds), but the statement
was not final: the old host has the image and its lock back, `BreakLock` finds
an unexpected holder, and the handover hangs. Deleting the old user before the
grant does not close it (tried once, not kept): the Stage can come before the
deletion. A backend without such a lock would have two writers. So the generation
in the binding names its boot, and the plugin stages nothing of another one
(`stageByOldName`). For the same reason it needs no record of what was mapped
before the reboot: of such an attachment it says "unsure" whatever happened, never
"flushed" or "never staged" (`rebootSignsClean`). The provider cuts off what that
boot had, so nobody has to fence it (`ReleaseAlone`).

**R3. An `Unpublish` that overtakes its `Publish` must store a tombstone**, also
on a volume without a record. Trace (`ReleaseOvertaken`, `DoneIsFinal`): `Want`,
`Leave` (withdrawn), `Unpublish` answered as done with nothing stored,
`Publish`: a holder nobody releases.

`AttachmentRelease` has the callers of a planned move, which neither supersede
nor rebind. `ReleaseRecord` trusts no caller: every call of the backend may come
at any time, and the record alone decides. It needs all four rules of contracts
13.12: a statement for a newer revision, a superseded holder that stays on
record, the check at `AuthorizeHost` and `Promote` alike, and no end of a range
over a holder. A Fence up to the target's epoch less one ends every holder below
the target at once, also a superseded one.

A target that was never promoted needs no word: its host may be lost, and a Fence
of it would cut off its source. What counts is that the backend never **began** to
give it the right to write. A `Promote` that stopped in between leaves a right
that nobody can rule out, and then only its host or a Fence ends it.

**R4. A failed flush is not repeated for a volume behind a cache.** The kernel
reports a write-back error once; the next flush succeeds without the data. A
plugin that restarted during the flush does not know the outcome and says
"unsure" too, so it records the flush before it starts it. A volume without a
cache may repeat it.

**R5. No statement beside a Stage in progress.** The Stage has logged in; the
deletion of its user does not stop it. Refusal and Stage take the same lock.

**R6. A request to let go is refused while the guest uses the attachment.** A
move taken back leaves such a request behind. If the plugin had already refused,
the guest cannot start on that attachment, and central makes a new epoch.

**R9. A migration may succeed only when the source has no request on its way.**
Trace (`HandoffSignedUndrained`, `NoLostRequest`): `Issue`, `Freeze`, `Success`,
`Land`: the memory that was sent waits for an answer that only the source got.
The guest hangs, although the source let go and the volume is complete. So the
volumes cannot repair it, with a Fence or without. The ERI asks it of every
runtime: `MIGRATION_PHASE_SUCCEEDED` says that no request is outstanding
(contracts 13.15.8).

**R7. The provider does not know which boot of a host is over, and need not.** In
`ByBinding` every call may come late, and name an earlier boot, and `OneWriter` holds: the
binding has an address of its own, and its entry covers whatever used it. Two rules keep the
requests of a dead boot out of the next one (`OneBoot`). A host stages only what is bound to
its present boot (`stageAnyBoot`), and a revision that was bound to another boot is
refused (`generationNotCompared`). That a host takes new work only after it let go of what is
over is for order, not for the volume's safety (`workFirst`, `HostLost`).

**R8. An entry stops the clients of one binding, now and later.** The proof rests on four
rules: the binding with its address is on record before the credential goes out
(`grantBeforeRecord`), the client states that address (`unnamedClient`), the entry is read back
before anybody relies on it (`beforeReadBack`), and no other binding has the address
(`reuseAddress`). A word that a boot is over does not stand in for the entry: requests of
its clients may still arrive (`overWithoutEntry`).

`osd blocklist rm` names an address and nothing else, and Ceph may apply an answered one again
(read, v19.2.3: a client that changes its monitor sends it again, and a monitor accepts a
forwarded first copy whenever it arrives). If an address came back after its entry
was removed, a removal applied again would let the next one's old client write
beside the new one. The provider draws addresses at random, and none that has an entry. That one with a former
entry is drawn is left to chance: one in 2^64, and one in 2^28 with IPv4. The audit finds an entry
that is missing. Adding an address twice changes nothing.

**What came of the rules of `HostRejoin.tla`.** The model showed a lost host's return with a
record of ended generations at every provider. The record is gone, and the model with it.

| Rule | Mutation there | Mutation now |
|---|---|---|
| The binding is on record before its credential goes out | `grantBeforeRecord` | `grantBeforeRecord` (`ByBinding`) |
| A client states its address | `unnamedClient` | `unnamedClient` (`ByBinding`) |
| The next holder waits until the entry was read back | `replaceBeforeListed` | `beforeReadBack` (`ByBinding`) |
| Knowing that a boot is over does not replace the entry | `endedIsEnough`, `closeWithoutEntry` | `overWithoutEntry` (`ByBinding`) |
| No two bindings have one address | `reuseAddress` | `reuseAddress` (`ByBinding`) |
| An address whose entry was removed does not come back | `liftAndReuse` | `removedAgain` (`TicketRule`) |
| A host stages only what is bound to its present boot | `stageAnyGeneration` (held) | `stageAnyBoot` (`ByBinding`) |
| A returned host lets go before it takes new work | `readyUnclean` (held) | `workFirst` (`HostLost`) |
| A grant may name an earlier boot | `issueAnyGeneration` (held) | none: `ByBinding` always allows it |
| An ended generation is refused, by its name, and only after the write on the Host | `keepGeneration`, `recordWins`, `deadNamesTheHost`, `fenceBeforeEnd`, `ignoreRefusal` | none: nobody ends a generation any more |

### The end of an entry without a word (`TicketRule.tla`)

An entry goes once nobody can open a connection with the old rights any more, and nobody has
one open. The head of the model has the steps. Nothing in it is a time.

| Property | Meaning |
|---|---|
| `NoLateWrite` | once a Fence was answered, the old holder never writes again, whatever goes afterwards |
| `GoneIsGone` | an obligation goes only if no OSD of the map has a connection of the user with the right to write, and no ticket of it opens one |
| `NoUserLeft` | an obligation goes only after the user that the Fence kept |
| `OwedIsListed` | the entry stays while anybody owes it, also for another attachment with the same address |
| `TakenIsFresh` | an OSD that takes a ticket of now has no secret that seals an old one |
| `Goes` (liveness) | the entry goes by itself, once the client has let go for good and every OSD of the map answers |
| `NotOfBefore` (liveness) | an N of before the numbers began anew is read again, while the obligation is owed |

**T1. Tickets first, then connections, at every OSD of the map.** An OSD looks at a ticket only
when a connection opens. Whoever looks for connections first can miss one that an old
ticket opens afterwards. An OSD that is marked down may live, keep its connections and be marked up
again: it is asked too, and as long as it cannot answer the entry stays, or until an
operator purges it.

**T2. An OSD that takes a new ticket has no old secret.** It keeps three at most, without gaps, and new
tickets are sealed with the middle or the newest one. So the pass waits until the monitors have none below
N + 2; one secret less is not enough (`oneSoonEnough`). An OSD that is cut off from its monitors refuses the new ticket, and the
entry stays (`refusalIgnored`). Nothing is changed at an OSD.
It holds because an OSD never goes back to older secrets: what arrives from a monitor that
it left is thrown away (`strayCounts`), and a monitor gives secrets only under its lease (`monitorLags`).

**T3. A connection is known by its user, not by its address.** Trace (`byAddress`): the ticket was
checked, and the client has not stated its address yet. The OSD has taken its rights by
then. It lists such a connection with the user's name and without the address. The name also
tells apart two attachments that state one address (`TicketRuleReachBeside`).

**T4. The login is a proof only with a key that the same pass made.** A monitor gives tickets at a login without a look at
its lease. One that knows it is out of the quorum refuses new sessions, but not one that was made at another monitor
and moves to it, and until it knows it refuses nobody. Trace (`oldKey`): a monitor lags; the pass logs in there and gets
an old ticket; an OSD that is cut off too takes it, and has no connection; the entry goes, and
the client opens a connection with its own old ticket. A monitor that knows a key of after step 3
has seen step 3. A pass that finds the key replaced begins anew, and a key is lost with its process. A new user for
each pass says the same: a monitor of before does not know the user.

**T5. The kept user goes before its obligation.** The obligation is all that leads a later pass to the user. If it went
first and the process died, the user would stay for good (`userLast`). A kept user can log in anew at any time and
gets tickets of now, without the right to write. A connection of it at the time of the question keeps the entry, as the
name is the same. One that it opens later does no harm (`TicketRuleReachIdle`).

**T6. A user that an obligation names never gets rights again.** N is right only as long as that holds. Trace
(`givenAgain`): a Fence dies once it ended the user, and N is noted; the host is authorized again, and the user has its
rights back, with tickets above N; the Fence comes again and ends them; the entry goes too soon by that N. The volume's lock
alone does not keep the two apart, as a call may lose it and go on. Two writes carry it, both refused to a call that
lost the lock. The giver writes "raise" on the volume's record only while it has the lock, and then looks for an obligation. The
Fence writes the obligation, sees that it still has the lock, and only then ends the user: it deletes the user if it read
"raise", as a late command finds none then. Leave out one of `givenAgain`, `lockNotSeen` and `raiseNotSeen`, and rights
come after N. The order in the giver is a second safeguard, and not the reason: a giver that looked first is found out as it
writes "raise" (`askedFirst` holds). Only if that write is not refused either does the order count (`askedFirstNoLock`).

### Lost serialized on the Lease (`HostLost.tla`)

One host name: its Host object (incarnations 1 and 2), its host Lease
(holder `<hostUID>/<session>`, a resourceVersion, the lost marker), the
host's computelet (renewals, a restarted session, death, the
return), and the controller manager's hostwatch with cellcontrollers' admission, which
fails over and may leave one write on its way.

| Property | Meaning |
|---|---|
| `LostSerialized` | Lost never commits past a renewal of the incarnation it names (the write skew between the Host and the Lease) |
| `MarkedNeverRenewed` | a marked Lease is never renewed: its incarnation's sessions are never live again (B7.4b.17's deviation: a restarted session of the same incarnation is refused too) |
| `LostStaysLost` | a Lost incarnation has not renewed since the Lease state Lost was decided on |
| `DeadHostDeclaredLost` (liveness) | a host that stops renewing while it holds its incarnation's Lease is declared Lost or recreated, also across a failover between the marker and the Lost write |
| `OneRun`, `FenceIsForLoss` | the next epoch runs only once the host let go of the run or the run is cut off; only a run whose host was lost is cut off |
| `KeepsTheRest` | a returned host keeps a run that nobody ended |
| `WorkWaits` | a host gets no new work while it has a copy that its cell knows to be over |
| `ReturnedComesBack` (liveness) | a host that asked to come back may renew again |
| `ClosedEnds`, `GoesOn` (liveness) | a closed run is over in the end, also if its host came back in between; then the Machine goes on, unless it is held |
| `ClosedGoes` (liveness) | no working host keeps the guest of a closed run, held or not, whatever becomes of the Fence |

**Result.** With the marker (`HostLost`), every property holds. Without it
(`lostWithoutMarker`, the rule before B7.4b.17), TLC finds the write skew:
`Observe` (the Lease at rv 1), `AdmitRead` (held by the current UID at rv 1),
`Renew` (rv 2), `Commit`: a live host is declared Lost.

The return is two writes: first the Host (`DecideClear`), then the Lease (`DecideDrop`).
The host asks for it by echoing the marker of this very loss. So a leader that finds a
marked Lease and no Lost can tell a declaration that it has to complete from a return
that it has to complete. Every write of the hostwatch on the Host needs the version it
decided on (`blindHostWrites`): today Lost is applied with the UID alone.

**The run of a VM** (`HostLostRun`). The one write that closes its record says why. Whoever
closes it may have old news, so a host that is back at that moment has this one run restarted
for nothing, and never a second writer. While the host is lost, the Fence follows. Once it is
back, it lets go of the run itself, and that is enough: if only the Fence counted
(`onlyTheFence`), the Machine would be stuck, as nobody makes one for a host that works.

The closed record is also what tells the host to let go, not the end of the Fence. A Fence may stay open for good:
its provider is gone, or an operator never confirms (`HostLostOpenFence`). Until then the host would keep a guest that
nobody wants any more (`tellsAfterFence`). Nothing leads back to a closed epoch, so there is nothing to wait for. The
next epoch still waits for the Fence. Whatever may keep the VM on its host is asked before the record is closed.

A returned host gets no new work while it has a copy that its cell knows to be over. Before
the cell knows, it cannot hold work back: central's Fence is enforced at the backends, and a
cell without a connection to central learns of it later (`HostLostUntold`). So for that long
a new guest there may still reach the old one, which the proposal accepts.

### Delegation to a cell (`Delegation.tla`, `SubjectRecord.tla`, `CellAnswers.tla`)

The protocol is the M5 plan (`2026-12-23-ectobase-m5-cell-autonomy.md`),
sections 3A, 4 and 10, and the contracts note of the same day. "Rule n" below
is one of the binding rules 1–14 of its sections 10.11 to 10.14. They come from
these models. D1–D11 are counterexamples to the text before them, and stay as
configurations or mutations that must fail (D6 was found by reading).

`Delegation.tla` has the whole protocol. `SubjectRecord.tla` has one subject,
and takes apart what the first does in one step: the record, the grant object
with its two finalizers, late creates and deletes, the release. It runs once
as central's assignment and once as the assignment copy in the cell.
`CellAnswers.tla` has the backend's answers to a cell's release or Fence, for any
cell in any state, and which refusals prove that the call is done.

| Property | Meaning |
|---|---|
| `OneHolder` | at every backend, at most one execution has effective access. Access, not execution: a partitioned host's old VM may run on. A higher epoch does not cut a lower one off (Ceph), only a Fence or a release does |
| `OneOwner` | all holders of a subject are of one assignment |
| `HolderIsDelegate` | a cell has access only under the active delegation, inside its range |
| `RevokedNoAccess` | what a backend answered as revoked, by a Fence **or by a release**, has no access there and is never active there again |
| `StartNeedsAll` | no execution starts before every backend accepted the delegation |
| `ReplacementAfterRevocation` | no replacement is issued before every backend that has, or may still get, a base grant of its predecessor revoked it (not for a subject that a restored central forgot, D7) |
| `ActiveAlone` | no assignment is Active while a backend that accepted it serves another one |
| `AcceptedDisjoint` | no epoch of a subject is ever delegated twice, whatever central forgot |
| `IssuedDisjoint` | central never issues an epoch of a range it handed out; only without a restore of central (D7) |
| `RevokingNeverReopens` | the phase never goes back from Revoking or Revoked (a restore aside: there `RevokedNoAccess` holds) |
| `CellEpochRises` | in the cell the epoch rises by one, and only once every subject the old execution asked for is fenced or released; a bound execution keeps its host |
| `PastIsFenced` | the same for what a past execution asks for later: the record missed nothing (not after a restore of the cell, D8) |
| `HolderRecorded` (`SubjectRecord`) | whatever has access is named by the record that the next Fence, `Revoked` and the next epoch go by |
| `DoneIsExcluded` (`CellAnswers`) | what a cell takes as done never has access again |
| `AnswerEndsIt`, `KnownIsKnown` (`CellAnswers`) | every release or Fence of a cell gets an answer that ends it; a cell whose delegation was accepted is never told `NOT_DELEGATED` |
| `NewerRangeStands` (`CellAnswers`) | a delegation ends only by its own release or a Fence that reaches its end, or as the one prepared beside it takes over |
| `DroppedIsOver`, `DropsOnlyWhatIsOver` (`CellAnswers`) | a record is dropped only once every delegation on it is over, and nobody holds the subject ever after |
| `LocalRecoveryCompletes` (liveness) | with no step of central, a started local recovery ends with the next execution running |
| `RevocationCompletes` (liveness) | a revocation completes, also a partial one, after a crash or a restore of central |
| `RestoredCellRecovers` (liveness) | a cell whose etcd was restored gets out again by itself: an execution runs with every granted subject recorded and in effect |
| `RecordEmpties`, `RemovalCompletes`, `OrphanGoes` (liveness, `SubjectRecord`) | an ending assignment empties its record; a removed subject leaves it; a grant that no entry stands for goes |

The `DelegationReach*` configurations show that the model gets to: a
local move with central down; a central that crashes with one of two backends
revoked; a replacement running in the other cell; a restored central that
delegates again above a range it forgot; a move of an execution with an added
volume, and with a volume or an interface that came back; a restored central that
gives out a range again that the network accepted.

**Result.** With rules 1–14 every property holds, in every configuration that
checks it; `IssuedDisjoint` and `ReplacementAfterRevocation` cannot survive a
restore of central that forgets (D7).
`DelegationRogue*` show that the backends alone keep one holder and one owner,
whatever the cells send.

#### D1. A delayed `Delegate` is accepted after a complete revocation

Trace (`DelegationAsWritten`, `RevokedNoAccess`): `Issue`, `StartRevoke`,
`ReleaseLand` at both backends, `UnfenceLand`, `DelegateLand`. The `Delegate`
is still on its way when the revocation completes. The network backend never
saw a delegation, so its `Unfence` lowers the watermark as it did for any
Machine, and the `Delegate` is then above it. **Fix:** rule 1, or rule 2. Each
is enough alone for delegated Machines. For an undelegated predecessor only
rule 1 helps: its late `Publish` has no record.

#### D2. `Delegate` accepted beside a live holder after a restore

Trace (`DelegationAsWrittenRestore`, `OneHolder`): `Backup`, `Issue`
(undelegated, epoch 1), `PublishLand`, `Restore`, `Issue` (delegated, base 1),
`DelegateLand` twice, `Activate`, `Begin`, `Bind`, `AuthLand`. Central forgot
the first assignment, whose holder nobody fenced. **Fix:** rule 3.

#### D3. A release that answers OK without a record lets its `Delegate` back in

Trace (`DelegationRogueRestore` with `releaseAnswersBlindly`,
`RevokedNoAccess`): a restored central issues assignments 2 and 3 while the
backend still serves the forgotten assignment 1. The release of 3 answers OK
because 1 is active, and changes nothing; then central's Fence ends 1; then
the delayed `Delegate` of 3 is accepted, after its release. **Fix:** such a
release is refused (`DELEGATED_TO_ANOTHER`), and central must Fence.

#### D4. A cell's Fence built from the grants that exist misses a late one

Trace (`DelegationVolumeRecordOnly` with `fenceBaseGrants`, `OneHolder`): the
first execution has the network subject; `AddVolume`; `Freeze` (the controller
lists the base grant copies: only the network); `DelegateLand` (the volume's
copy arrives); `Admit` (it sees the copy and no Fence, and sends the create of
the volume's grant); `CreateFence` (the network only); `CellFenceLand`,
`Bind`, `Move` (the epoch rises); `Commit` (the late grant of the old
execution); `AuthLand`; `Bind`, `AuthLand` of the new execution: two hosts
hold the volume. A live read when the Fence is built is therefore not enough,
and neither is a second look at the grants when the epoch advances (both
mutations include it). **Fix:** rule 6.

#### D5. A base grant created after `Revoked` belongs to no Fence

Trace (`DelegationVolumeTwo` with `addUnrecorded`,
`ReplacementAfterRevocation`): `Issue`, `DelegateLand`, `StartRevoke`,
`ReleaseLand`, `Conclude` (every base grant that exists is revoked),
`AddVolume` (another controller's create lands), `Issue`: the replacement
exists while the old cell can still be delegated the new volume. **Fix:**
rule 6 on the assignment, where `Revoking` is the freeze.

#### D6. A Fence wholly below the active delegation was refused (liveness)

Found by reading, not by a trace, and no configuration fails without the fix.
A volume released and handed to another Machine while the first Machine's
Fence still lists it left that Fence Failed for good. **Fix:** rule 7, as
modelled in `FenceLand`; safety holds with it.

#### D7. "Never issued again, also after a restore" cannot be central's promise

`DelegationReissue`: a central restored from before an assignment writes the
same epochs again. No rule in central can prevent it, since it forgot. What
holds in every configuration is `AcceptedDisjoint`: the backends never accept
them twice. Central gets past the forgotten range only by the end that a
backend's refusal names (`RaiseFence`, on an operator's order), and must
persist it in the subject's counter before it issues again.

The same holds for a volume that central added and then forgot
(`DelegationCentralForgetsVolume`, `ReplacementAfterRevocation`): it revokes
what its record has, and issues a replacement while the old cell still holds the
forgotten volume. Nothing unsafe follows: that volume's backend refuses its
next `Delegate` (`DelegationCentralForgets` passes). But the old cell keeps the
volume until an operator has it fenced.

#### D8. A restored cell forgets an added volume and gets it twice

Trace (`DelegationCellForgets`, `OneHolder`): a volume is added to the first
execution and authorized (`AddVolume`, `DelegateLand`, `Begin`, `Bind`,
`AuthLand`); `CellRestore` to before it; `Freeze`, `CreateFence` (the record
has the network only), `CellFenceLand`, `Move`, `Bind`, `AuthLand`: the next
execution records the volume and is authorized beside the old holder. **Fix:**
rule 8. `DelegationCellForgetsFixed` passes, and `DelegationCellForgetsLive`
shows that the cell gets out again: the refused grant makes it fence its
epoch, the volume is in the record by then, so that Fence covers the old
holder.

#### D9. A create that lands after its entry went leaves a grant for ever (liveness)

Trace (`SubjectRecordNoSweep`, `OrphanGoes`): `Record`, `AdmitCreate` (a
controller that is deposed then), `Create`, `Delete`, `Release`, `Drop`,
`RemoveFinalizer`, `CommitCreate`. The backend refuses the grant (safe), but
nothing deletes it, so it keeps its name and the assignment's finalizer.
**Fix:** rule 9.

#### D10. A frozen entry without a grant never leaves the record (liveness)

Trace (`SubjectRecordFrozenEntry`, `RecordEmpties`): `Record`, `CellAgentPhase`
(Revoking), `Freeze`, `CreateFence`, `FenceLand`. The entry may go only after
a release of its grant, the grant does not exist, and it may not be created for
a frozen epoch. **Fix:** rule 10.

#### D11. A cell never gets rid of an old range of its own assignment (liveness)

A volume is removed and added again under the same assignment, and the cell
still has the old epoch: from a backup, or from a create that landed late. Its
release or Fence was answered `STALE_EPOCH`, which its library does not take as
done (`CellAnswers` with `oldRangeIsStale`, `AnswerEndsIt`). **Fix:** rule 13.
`DELEGATION_ENDED` and `DELEGATED_TO_ANOTHER` do prove that the epoch is
excluded, but only for a cell that recorded the subject after its delegation
was accepted (rule 14).

#### What the models need from the protocol where the text leaves it open

- After a restore central must learn the end or the watermark that a backend
  names in its refusal, persist it, and issue only above it. It raises a Fence
  above its own knowledge on an operator's order only.
- A restored central may believe an assignment Active that a backend already
  ended. Nothing unsafe follows. The cell's calls are refused, but no message
  tells central; it must compare its assignments with the backends after a
  restore.
- A volume removed and added again under the same assignment gets a new range,
  so a refusal must go by range and base grant UID, not by the assignment UID
  alone. The same holds for an interface.
- Records grow with the subjects ever delegated (rule 4). Only a bound on the
  age of a request would allow their collection; the protocol has none.

### Counterexample scenarios (regression fixtures)

In `VolumeClaims` the starting state `Between` has the claim of `web` after `db` gave up
the disk. The user has removed it from `web` and the assignment write is outstanding.
Each scenario allows only one key to send a clear. Both pre-fix runs violate
`OneMachine`. Both fixed runs check all three safety properties.

| Who sends the clear | Unfixed | Fixed | Counterexample |
|---|---|---|---|
| The previous holder's worker | `ScnForeignReleasePreFix` | `ScnForeignReleaseFixed` | The cache still lists the disk under `db`. Its worker sends a clear for `web` without marking the assignment. The record and grant of `web` arrive before the clear, then `db` gets its own grant |
| The current holder's next pass | `ScnLateRecordPreFix` | `ScnLateRecordFixed` | The pass sends the clear after an unanswered record write. The user adds the disk back and the record arrives. The grant of `web` appears, the delayed clear succeeds and `db` also gets a grant |

Each migration scenario below has an event recorded in `ev` when it happens, and a property
gated on it, so its counterexample must contain the scenario. The unfixed
variant must fail, the fixed variant must pass (with every safety property,
G1, G3 and liveness).

| Scenario | Unfixed: fails | Fixed: passes | Counterexample (unfixed) |
|---|---|---|---|
| a cancellation committed, its response lost | `ScnCancelRespLost` (pre-fix) | `ScnCancelRespLostFixed` | the provider acknowledges the cancel (`Cancelled`) before the relay applies it; the answer is lost; the repeated cancel is acknowledged the same way; central rolls back and ends `RolledBack`; the relay forwards Complete before the acknowledged abort takes effect |
| a cancellation committed, then the provider restarts | `ScnRestartAfterCancel` (pre-fix) | `ScnRestartAfterCancelFixed` | the acknowledged cancel was not persisted; `ProvRestart` loses it; the rolled-back attempt transfers |
| attempt A cancelled, attempt B started, a delayed A request arrives | `ScnLateOldRequest` (pre-fix) | `ScnLateOldRequestFixed` | A's target is lost, A is withdrawn as NotStarted, A ends `RolledBack`, `Retry` starts B; A's old `Migrate` reaches the provider, A's receiver still listens on the lost host, the relay forwards A's Complete |
| a `Promote` admitted (issued) before a quarantine, applied after it | `ScnPromoteWindow` (2c, no envelope) | `ScnPromoteWindowEnvelope` (Stage 4); `ScnPromoteWindowFixed` (2c: safety, G1, G3, liveness) | `ForeignAppears`, the migration commits, `IssuePromote`, `ApplyPromote`, `Requarantine`, `Resume`: the guest resumes on a quarantined host |
| the runtime resumes, the response and the journal's completion are lost | `ScnResumeRespLost` (pre-fix: M1) | `ScnResumeRespLostFixed` | M1's trace |
| the Host UID replaced while a promotion is pending | `ScnUidReplaced` (2c, no envelope) | `ScnUidReplacedEnvelope` (Stage 4); `ScnUidReplacedFixed` (2c) | the migration commits, `IssuePromote`, `ApplyPromote`, `ReplaceDest`, `Resume`: the guest resumes for an incarnation that no longer exists (central then recovers the epoch under a Fence) |
| destination VMM death after the paused receive, before central's commit | `ScnDeathBeforeCommit` (pre-fix) | `ScnDeathBeforeCommitFixed` | M4 (death1) |
| destination VMM death after the commit, before the runtime promotion | `ScnDeathBeforePromote` (pre-fix) | `ScnDeathBeforePromoteFixed` | M4 (death2) |
| destination VMM death after the runtime resume, before the ack | `ScnDeathAfterResume` (pre-fix) | `ScnDeathAfterResumeFixed` | M4 (death3): the resume's success reaches the journal, the guest is dead, nothing recovers |

For the two window scenarios the "unfixed" variant is 2c (every fix in,
no envelope): the window is closed only by Stage 4 (below).

**The recovery contract for a dead destination VMM** (`ScnDeath*Fixed`,
`MigrationFixedPaused`): never two copies executing with unfenced I/O
(`AtMostOneUnfencedExecuting`), never a resumed source
(`SourceNeverResumedAfterPNR`), ownership kept at the source epoch (the
stranded case, M5) or rolled forward to the target epoch, and then recovery
(`Recovered`: the recovery epoch, its copy booted under the Fence). After the
resume (death3), completion is idempotent: a repeated `Promote` answers `lost`
or the earlier success, never resumes twice, and the journal entry closes
without an operator (`ScnDeathAfterResume` requires `~pj`). Live migration
preserves execution state through a successful transfer, not through a
later destination failure: the recovered copy boots from its disks.

### What 2c guarantees, and what needs Stage 4

Checked with every fix in and no envelope (`MigrationFixed`,
`MigrationFixedPaused`, `MigrationFixedTwo`, `Scn*Fixed`):

| Guarantee | Property | 2c | Stage 4 |
|---|---|---|---|
| G1: the guest does not execute on the destination before a `Promote` the computelet issued after a passing gate (no power-on, restart or relay fallback starts it) | `StartsOnlyViaIssuedPromote` | holds | holds |
| G3: a `Promote` is issued only for a committed epoch, the current incarnation, no inventory quarantine, an unsuperseded assignment | `IssuesOnlyWithPermission` | holds | holds |
| at most one copy executes with unfenced I/O; strictly one without recovery | `AtMostOneUnfencedExecuting`, `AtMostOneExecuting` | holds | holds |
| the source never resumes after the point of no return | `SourceNeverResumedAfterPNR` | holds | holds |
| the destination owns the Machine iff central advanced the epoch | `DestOwnsIffAdvanced` | holds | holds |
| a rolled-back attempt never transferred | `NoTransferAfterRollback` | holds | holds |
| `Promoted` only after a runtime resume ("VMM absent" never success) | `PromotedOnlyIfResumed` | holds | holds |
| a committed migration completes, rolls back, or is recovered | `CompletesOrRollsBack`, `CommittedDestinationExecutes`, `ScnDeath*` | holds | holds |
| G2: the destination is still permitted at the instant the runtime resumes the guest | `StartsOnlyWithCurrentPermission`, `ScnPromoteWindow`, `ScnUidReplaced` | **fails** (both window scenarios) | holds, with the envelope checked at the resume (M6) |

What G2's failure means in 2c: a `Promote` issued just before a quarantine or
an incarnation replacement can still resume the guest. It resumes the copy
that owns the committed epoch, so exclusion holds. After an incarnation
replacement central recovers the epoch under a Fence. What 2c does not give
is §4.8's "an unresolved inventory must not let a promotion activate I/O next
to an unexplained machine" at the instant of the resume.

### Paused receive is a provider contract

Paused receive is an ERI guarantee (`eri.ectobase.dev/migration-paused-receive`),
not a model fact. The model assumes the provider keeps it. For Cloud
Hypervisor 55 a spike established it:

- `CompletePaused` keeps the target parked: no guest instruction runs;
- the parked target survives a provider daemon restart while the VMM lives
  (modelled: `TgtProvRestart` keeps it paused and keeps the durable state);
- the VMM's death loses the state (modelled: `VmmDies`, M4);
- a repeated `vm.resume` is not idempotent at the CH API (it fails on a
  running VM), so the provider must answer a repeated `Promote` from its
  durable promotion state (modelled: `resumeNotIdempotent` breaks liveness).

The integration tests must keep proving this for every supported CH version
(the decision's list: provider restart, destination VMM death, lost resume
response, crash between resume and journal completion, power-on of an
unpromoted target refused, unsupported runtime version excluded, and the
rest).

### Precision of the design's statements (harmless, but stated wrongly)

#### P1. F-add can commit after the Host's UID changed; an entry can go while a hold is on

[af] §4.5 called F-add "stable in the needed direction: once H's UID ≠ `u`, no
hold on a `u` copy can ever be added again", and §4.6 item 5 said "a retired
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
The safety invariants hold in every configuration. [af] §4.22.4 has the
corrected wording.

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
  target wrote before its destination turned ineligible. [af] accepts the
  consequence (roll forward), but "Central does not hand off while the
  condition is False" holds only for the condition as central sees it.
- **N6. With recovery, the model checks at most one executing copy with
  unfenced I/O, not one physical guest.** A lost source may still be running
  when its epoch is recovered elsewhere, and a kept target may hold a received
  guest; the Fence cuts their I/O. `AtMostOneUnfencedExecuting` is checked
  with recovery; the strict `AtMostOneExecuting` (one executing copy) without
  it (`MCMigrationStrict`). Network, storage and execution exclusion are
  separate mechanisms ([af] §4.22.5).
- **N7. Closing a dead VMM's `Promote` is not load-bearing in the model.**
  Without `CloseLost`, the entry stops being `CompletionPending` once recovery
  supersedes the epoch, quarantines the host as `Uncertain`, and the
  operator's `journal resolve` (fair in the model) clears it. In practice it
  saves an operator action on every destination VMM death.
- **N8. Breaking only the verified holder's lock is not load-bearing in the
  model.** With credentials revoked first, no client other than the
  verified old holder can hold the lock when it is broken, so
  `breakAnyLock` still passes. The check guards against holders the model
  does not have (a third party, an old instance of an earlier hop that got
  its entry back out of band).
- **N9. That no disk is plugged during a move is not load-bearing in the model.**
  `plugWhileMigrating` passes: which disks the instance names does not change while a move is
  on record, and the host sends a guest only once it has all of them and no call is open. So
  nothing is left to plug. The rule keeps a host from trying.
  `plugWhileTaken` passes too: the machine takes no second disk of a name, and the
  `DetachVolume` makes every call before it late. The wait spares a call that is refused.

## What the models abstract away

**Allocation.tla**

- One resource (CPU), demand 1 per copy. No NICs (NIC grow, shrink, the
  Attach gate, foreign NIC usage), no sibling exclusion, no entry cap, no
  `restorePending`, no takeBack.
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

- At most two live attempts (A, B) of one Machine from one source; no
  offline mode, no drain concurrency. An attempt's identity (its ID, bound to
  the Machine UID, source epoch 1 and its endpoint) is the attempt's name; a
  request naming one attempt with another's endpoint is not modelled (the
  provider refuses it, [af] §4.22.1). Each attempt has its own target and
  receiver; endpoint reuse across attempts is not modelled.
- Central reads the API's current state; staleness comes from the target's
  asynchronous `MigrationTargetReady` report.
- The destination's eligibility is `ok` or `overcommit` plus the inventory
  quarantine flag; a foreign machine and `restorePending` are one flag.
- Recovery is abstract: a source host loss, the operator's recover annotation,
  or (after commit) a lost, replaced or VMM-dead target starts it; the Fence
  is created and enforced in one step; the next epoch boots elsewhere from
  the disks.
- Time-outs and cancellation can start a rollback at any moment.
- The relay's freeze, marker and Complete are one step; a failed freeze is
  `SendFails`. `CompletePaused`'s "persist `ReceivedPaused`, then acknowledge"
  is one step (`CompleteArrives`).
- The network and volume `Promote` calls are one step (`PromoteNV`), not
  journalled separately; the journal holds the runtime `Promote`.
- Before `FixM2`, nothing is assumed to report a dead destination VMM.


**WriterHandoff.tla**

- One Machine; hops start from a promoted guest (no abort, no rollback, no
  recovery handoff: `Migration.tla` covers those). Hosts h1, h2, h3; hop 3
  returns to h1.
- Ceph's blocklist application is asynchronous (`BlApply`); "read back" is
  taken to mean the entry is in effect at every OSD (the OSD map barrier).
- The dm table swap is one step; a crash around `suspend`/`load`/`resume`
  (requirement 14) is not modelled. The read-only map, its unmap after the
  swap, and the dm error table at retire are folded into the krbd states.
- The network identity is one value (the hop that holds it).
- `FenceMode = "expiry"` stands for today's derived duration; an entry lapses
  only while its host is partitioned or stalled (otherwise the retire's
  unmap would remove the client first).
- One storage provider; per-volume handoffs run independently and in any
  interleaving.
- Not modelled (decided after the model, [af] §4.25, §4.26): the 2106 bound
  of a Ceph entry (an evidence-mode entry never lapses here); the cluster-wide
  obligation record (F1: one provider here); obligation IDs and the
  conditional release (F3: `Release` checks live evidence, so stale evidence
  cannot occur); a shortened entry kept until it lapses (F2); integrity
  incidents and their acknowledgement; and CF.4's refusal of new access
  (`Grant`, `NodePromote`) while an owed entry is missing. `WriterHandoffOob`
  shows such a breach is detectable, not that no new writer is admitted
  during it.
- Signed handover: `Durable` names the volumes whose runtime acknowledges a
  write only when the OSDs have it. For Cloud Hypervisor on krbd this was read,
  not measured. The disk is opened O_DIRECT; dm-linear only remaps; krbd has no
  volatile cache and completes a write on the OSDs' on-disk answer. The pause
  stops the vCPUs, then drains every request in flight (30 s, else the
  migration fails and the source goes on), and the target takes the queues up
  at the used index. So at the success nothing is acknowledged and not stored,
  and nothing is in flight. The model is weaker: a write may still be on its way,
  except for the volumes in `Drained`. The storage properties do not rest on it.
- The host's journal is one write (`gate`), and nothing is decided anew; that a
  restarted computelet reads it is for the code's tests.
- A cell that lies about `Durable` harms its own guest's data, never another
  writer.
- After an unsure flush the entry is lifted only when no write of the unmapped
  client is on its way (`~infl`). The provider cannot see that directly; it
  rests on the OSDs dropping requests of a closed connection.
- The deadline is "any time after the commit": safety does not depend on its
  value. A loss of the target's host is the lost-host path, not modelled here.

**TicketRule.tla**

- An entry is added, read back and removed in one step each, and what a Fence waits for is
  one value. `entries.go` has the locks for that; `WriterHandoff` has late commands.
- That an answered removal takes effect only once is an assumption, and Ceph does not promise it: a client that
  changes its monitor sends a command again. It does harm only if another attachment has the same address
  and is fenced between the two (`removedAgain`). Addresses are drawn at random: two are the same once in 2^64
  draws, and once in 2^28 with the IPv4 range. The audit finds an entry that is missing.
- A monitor that lags gives old tickets at a login, also to a user that is over. So a client has every
  ticket here that there ever was for its user, up to the user's end. All else that a
  monitor answers is as of now: that is its lease, which is assumed to hold. `auth dump-keys` is
  answered by the leading one alone.
- An OSD has two secrets here, not three, as the monitors have: the last that sealed old tickets is one closer.
- A login with a key that another pass replaced may still succeed here, at a monitor that lags. It is safe as well.
- An OSD that is marked down applies no write, as its peers refuse it. A pool with one copy has no peers.
- A request that waits in an OSD goes with its connection (`osd_discard_disconnected_ops`, Ceph's
  default). With that switched off, the rule is not shown.
- Rights are given to a user that had them before only in the configurations with `Calls`. There a
  user that is gone stays gone: the next one has another name and another address, and its own obligation. What a purged OSD still does reaches nobody.
- The model ends with its last secret. The real ones go on, so `Goes` counts from an N that
  the model can leave behind.

**VolumeClaims.tla**

- One Volume UID and two Machine keys with fixed UIDs. The work queue runs at most one pass for a
  key at a time. A pass can stop after taking a range. Record writes and clears can still land later.
  The model checks concurrency across keys, excluding overlapping leaders processing the same key.
- The holder index may show any past holder. `OnlyHolderClears` checks that the worker that
  sends a clear has the right key. The assignment mark protects against a record write that
  outlives even that worker's own pass. All outstanding record writes for an assignment share
  one version. A successful write or mark invalidates them. A second mark for the same claim
  has nothing left to invalidate. Taking another range changes the epoch and the Volume version.
- The model groups a Machine's assignments together. `grant` counts Machines with access. Ending
  a grant includes the backend's confirmation. `SubjectRecord` covers late grant writes and
  retirement of an entry. `LiveDisk` covers the host and guest. The checks here concern safety,
  with a witness for a handover. They give no bound on how long either Machine waits.

**LiveDisk.tla**

- **A proposal.** The number that orders `AttachVolume` and `DetachVolume`, and the plug into a guest that
  runs, are not in the code. `Give`, `Take`, `Stage`, `Unstage` and the move are.
- One volume and one Machine. Not covered: two volumes of one guest, whose names or slots
  could collide; the count of disks; a host without a free slot.
- What the host checks before a Stage and a plug (the grant, the binding, the allocation) is
  one step here: `Allocation` and `Delegation` have it.
- How an attachment ends at its backend is `AttachmentRelease`: `Unstage` is the host's word and the
  release at once. A failed flush is not here.
- A move is only its beginning, its end and the comparison. Its own faults are in `Migration`,
  `CellLive` and `Handover`. The volume stays one attachment through a move: that it changes hands is
  left out.
- A guest lets go in the end (`WF(Eject)`), or is started anew. One that never does keeps its disk.
- The numbers of the calls only rise. In the model a call is "late" once a `DetachVolume` with a higher
  number reached the runtime; a `DetachVolume` that itself arrives late is left out.
- `Land` and `Record` are two steps, and the runtime may die in between. That the VMM serves one
  request after the other, and tells the truth about its disks, is an assumption.

**AttachmentRelease.tla, ByBinding.tla**

- One volume, one host per epoch; a block is one value, applied at every OSD at
  once (contracts 13.16.19 says what that stands for). Signatures are perfect; keys and certificates are not
  modelled. `prov`, `p` is one record written in one step.
- A reboot ends an attachment: the Machine goes on with a new epoch.
- `ByBinding`: a revision is only compared within an epoch, so `ByBindingEpochs` and
  `ByBindingAgain` together are all cases of three bindings with at most two revisions an
  epoch. Left out are a fourth binding, a third revision of one epoch, a third host and a
  second restart of a host. All in one configuration it was not completed: no violation in
  175,951,167 distinct states, every level down to depth 12.
- `ByBinding`: that a binding gets an address that no binding of this volume had before is an
  assumption, and so is that a host stages only what is bound to its present boot. The
  computelet compares that with its Host, which has the boot's id. The plugin compares too,
  but not once it lost its record. An entry goes only on evidence that no client is left, so
  a binding that is cut is followed no further. A lost host, a failed flush and requests
  that arrive early only take steps away from the adversary: the safety runs leave them out.
- **Who knows what is current: assumed, not shown.** The models let these parties know
  something that a real one only reads or is told:
  - *The plugin knows in which boot a binding was used* (`Say`). It has that from its own
    record on disk. If it is wrong, a binding of its own is cut off, and never a second
    writer let in.
  - *Central knows that a cell is lost.* A Fence may come while the hosts work; they then
    lose the fenced disks. No property says that central was right.
  - *Somebody asks for the end of a binding.* Core has it in its grants. For one that a
    restored cell forgot nobody asks (`ByBindingRestore`).

**Handover.tla**

- Two attempts, to the same cell or to another one: what a target cell that is
  lost for good (`dead`) is then said to have lost is both. If the first one is
  only declared Lost (`lostT`), the second attempt goes elsewhere.
- **What the model missed.** In its first version central knew at once, and
  without a record, whether it had given the order, and the loss of the new cell
  only ever met a valid loan. So it did not show that the code answered a confirmed
  loss with a Fence of the prepared loan, which would have cut off the healthy VM
  in the old cell. `GiveUp` and `fencePrepared` are there since.
- A backend is a disk, and gives no help: `WithdrawTaken` ends a valid loan if it
  is asked to. The contract has every backend refuse that since 2026-12-27
  (`only_prepared`), and the model checks the two safeguards one by one: all other
  configurations have a central that errs in nothing, and backends that obey;
  `HandoverRefused` has a central that errs (`giveUpOldRead`), and backends that refuse.
  A Fence is not refused that way (`fencePrepared`). `HandoverInterface`, a VM that has one
  grant whose backend obeys, went with the rule: no backend may obey any more, and
  every mutation that it had fails on `HandoverMany`, too.
- **What it missed later.** The new cell had nothing before its promotion, and
  central's decision ended every loan at once. In core central waits there until the
  new cell let go of the interface. So the model did not show that a cell whose host
  was lost before the takeover was kept from cutting it off, and that the VM started
  nowhere until that host was back. `tgt`, `TargetsLetGo` and `targetNotCutOff` are
  there since. That a lost host's own record of it stays until it is back, or its Host
  is deleted, is not in the model: nobody waits for that.
- **What it missed until 2026-12-26.** The old cell's host always had a word to say,
  and knew of the order as soon as it was on the cell's record. So the model did
  not show that a VM whose guest had ended just then was given away, and that
  central had to decide about a guest that could not have left. `Tell`,
  `StaysUntold` and `LosesIt` are there since. The order is a write to the
  object of one run, so one that comes late finds that run ended
  (`orderOutlivesRun`).
- The transfer is one step, and the source's word about it is final and always
  right, if there is one; `Migration` has the detail. How the guest's writes are known to have
  arrived is `WriterHandoff`'s.
- A promotion that was sent can arrive at any time from then on, and again after
  it was refused. Of the other calls only the preparation of a loan can be late.
- A cell that is lost for good stays lost, and central knows it because an operator
  confirmed it. One that is only declared Lost may live, take over and come back at
  any moment. A cell that comes back finds its calls refused, as in
  `Delegation`.
- `Decide` can happen at any moment once it is allowed. That is wider than the
  design, which decides only for a reason (`Needed`); that the reasons are enough
  is what `Ends` shows.
- That the new cell never promotes after it said that it has no guest is not
  needed: with `outTooEarly`, which breaks that order, everything still holds,
  as the record decides.
- `Withdraw` and `Retire` are one call at a backend, central's release of a base
  grant with `ends_delegation`, and `past` is the end of the ended delegation that
  it leaves. The call does not look which loan is valid: `OverStaysOver` is why it
  need not. `Decide` is central's Fence up to the base epoch of the prepared loan,
  which a backend refuses once that loan is valid.
- A power-off is not in the model. It is carried out by the same party as a
  deletion.

**PlannedMove.tla**

- How a grant is handed over, let go or fenced is one step here;
  `Migration`, `WriterHandoff`, `AttachmentRelease` and `ByBinding` have the
  detail. So is a live transfer: an outcome that central does not know yet
  is `Migration`'s.
- A place is one unit of a host's room. Cell and host are chosen in one step;
  network slots, plugins, storage and a live target's migration group only
  make the set of fitting hosts smaller and are not modelled.
- A lost host stays lost, and its guest is gone once its epoch is cut off.
- A cell that uses an epoch again (`InRange`) replaces the reservation in one
  step. In code the new object can only be made once the old one is gone.
- The time after which an attempt gives up is "at any time while no host has
  room".

**PlannedMoveCells.tla**

- One Machine, and a number for a whole range of epochs. That a range is used
  up, and what a cell does inside one, is `Delegation` and `PlannedMoveCell`.
- The end of a loan is one step at all backends, and a Fence too. In between
  is `Delegation`.
- A cell's hosts are places. The reserved host can be lost, others are not
  told apart.
- A connection that breaks comes back, unless the cell is lost. For how long it
  is broken is open, so nothing may depend on it: only liveness needs its
  return.
- Central gives an attempt up at once when the new cell cannot be reached and
  the loan has not ended. In code that may take until its timeout.

**CellLive.tla**

- One VM and one disk. A network differs in that its promotion does not wait for
  the source's release, as the guest has left by then.
- How the guest gets over is one step here (`Leave`): `Migration` has the detail.
- The end of a source whose host does not let go is one step too (`EndSource`).
  The volume provider makes that Fence once its deadline is over.
- A cell restored from a backup is not here. For a target the same answers of
  the backend hold as for any epoch of the range (`Delegation`).

**HostLost.tla**

- Time is abstracted: the hostwatch may propose Lost on any copy of the
  Lease it reads. The observation window decides when a proposal is right,
  not whether the serialization holds.
- One host name; resourceVersions are one counter of the Lease; the Host
  write's preconditions are the Host's incarnation and its version. A deposed
  controller manager is a crash that may leave one write on its way. The fencing
  token on the marker and the Lost write (FI6) is not modelled.
- A new incarnation's takeover removes the marker (B7.4b.17 leaves it inert);
  readmission (§4.27) and an admin's removal of the marker are not modelled.
- One run, on the first incarnation of the Host. Its Fence is one step to make and one to
  enforce; a backend that refuses it, and the recovery of a whole lost cell, are not here.
  What enforcing takes at a volume backend is `ByBinding`. The brake and the operator's order
  only decide when a record is closed, and that may be at any time.
- That a host with a restored cell marks its own generation as ended is not modelled.

**Delegation.tla**

- One Machine, one volume and one network identity, at two backends. Two
  backends give every partial delegation and partial revocation; a second
  volume of a real Machine is one more independent backend.
- A message may land at any time after it was sent, and again: only history
  variables enable it. A crash, a partition, an outage or a restart of a
  provider is then "no step", since everything they know is durable.
- **Bounds.** Two cells. Two or three assignments: every property relates an
  assignment to its successor, and the third gives a delegation active between
  the two (D3 needs it). W = 2 is one local move, W = 3 two, W = 4 what a
  restored cell needs to get out. One host where the hosts do not matter
  (access is per epoch), two where they do. One backup and one restore of
  central, one restore of a cell, one late write at a time per side, one crash
  of central for liveness (for safety a crash is no step). Faults are combined
  in pairs, not all at once; changing subjects with a revocation *and* local
  moves is not covered in one run. Four larger runs were stopped unfinished,
  without a violation, and count for nothing: `DelegationVolumeTwo` with W = 2
  (28 million states), `DelegationRogueRestore` with undelegated Machines too
  (21 million), `DelegationCentralForgets` with honest cells (10 million),
  `DelegationThree` with W = 2 (9 million). These are bounds, not a proof.
- The volume's counter runs apart from the Machine's by 0 or 1 per assignment
  (`DelegationOffsets`, `DelegationLocalLive`), and so does the interface's; everywhere else all are equal.
  How the providers and grants encode `v + k` and `N + k` is for the
  conformance tests.
- A removed volume comes back once in an assignment (`DelegationVolumeAgain`,
  `DelegationVolumeAgainTwo`), with a second range above the first, as in the code. Both ranges
  have grants of their own, and every message of the first one may still land. Of two assignments
  only the first one does it. `DelegationInterfaceAgain*` have the same for an interface, at the
  network. No other Machine had the volume in between.
- `DelegationInterfaceForgetsOne` adds a restore of central to before the interface came back.
  Central then gives out the same epochs a second time, in the same assignment. With a second
  assignment too it was stopped unfinished at 14 million states, without a violation, and counts
  for nothing.
  The network accepts them once, and refuses the second grant. That it has to be removed and added
  again, or the Machine recovered, until central is above the forgotten range, is not modelled as
  liveness. `ReplacementAfterRevocation` is left out there, as with any restore that forgets (D7).
- `RestoredCellRecovers` assumes at most one host loss before the restore and
  one after it (each costs an epoch, and a range can be used up), W = 4, and
  that nobody revokes the assignment or removes the volume meanwhile.
- A cell's check at a backend is by cell and range. The contract checks the
  assignment and grant UID and the attachment's name too, and refuses a Fence
  at the end of the range: it refuses more.
- Host addresses, `effectiveHosts`, Notices, conditions, reasons and capacity
  are left out. "Ready base grant copy" is "the backend accepted". A backend that
  loses its record is not modelled: that record is the durable truth.
- Physical exclusion on a partitioned host is not claimed.

**SubjectRecord.tla**

- One subject. Three gens and three epochs for safety, two and two for
  liveness: an entry, its re-adding under the same name, and the next gen.
  At most two writes under way at once.
- In central an epoch stands for a whole range. `Delegate` is accepted only
  without a holder (rule 3); in the cell rule 8 is left out, so that the record
  is tested alone.
- The parent's own end (deletion of the assignment, its finalizer) is not
  modelled; `RecordEmpties` and `OrphanGoes` are what it waits for.

**CellAnswers.tla**

- One subject at one backend, a chain of three delegations with ranges of two
  epochs, each of the same or the next assignment, at a new or at the same base.
- The cells are not modelled but bounded from above: any call for any epoch of
  any delegation ever accepted, at any time. Whether a cell *makes* the call is
  for `Delegation.tla` (`DelegationReturns`: two backends, one over and one not).
- The Machine may go at any moment, also with a delegation that stands: core does
  not let it, and the backend does not count on that.
- The question to central is one step and its use another. One question at a time
  is modelled. An answer that does not come is a call that never goes on.

**None of the models covers** the boundary and credentials (§4.20), the snapshot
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
| `Touch` | cell agent delivers a spec change to an unbound copy, [af] §4.16 |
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

What the module calls central is the cell now, which moves a VM between its hosts by
itself (`internal/celllifecycle`, `CellLive.tla` for its epochs and the backend). It
still goes by `lifecycle/migration.go` for what ends an attempt. A move between cells is
`Handover.tla`.

| Model action | Code or design |
|---|---|
| `HandOff` | `celllifecycle/live.go` `live`: `handedOff` on the record, once the target said where it receives (`lifecycle.Endpoint`, which needs `MigrationTargetReady=True`, B7.4b.13 step 3c) |
| `DeliverHandOff` | `tell`; with `FixM3` it carries the attempt ID |
| `StartRollback`, `CauseRollback`, `RealCause` | `live`: `rollingBack` on the record; `lifecycle/migration.go` `RollbackCause` |
| `SwitchOver`, `Advance` | `arrive`, one write of the record, on `HandOffOutcome` = OutcomeSucceeded |
| `RoleExecution`, `PruneSource` | `project` (the target's role becomes `Execution`) and `activate`; `clear` deletes the old execution and its grants |
| `EndSucceeded` | no step of its own: the write of `arrive` ends the attempt |
| `WithdrawPlain`, `DeleteTarget`, `EndRolledBack` | `back` without a hand-off takes the attempt off the record; `clear` deletes the target |
| `WithdrawNamed`, `OutcomeNone` | `back`: `tell` with `withdrawn`, then `HandOffOutcome` (with `FixM3`: positive evidence only, [af] §4.22.1) |
| `Retry` | a new attempt (a new attempt ID, and the next epoch) after a rollback |
| `FenceBeforeEnd`, `EndByRecovery`, `Recovery*`, `OperatorRecover` | `lose` and `freeze` close the record, `recover` and `cutOff` have the Fence before the next epoch; `docs/operations.md` resolution of a stranded Complete (widened, M5) |
| `SrcCallMigrate`, `SrcTimeout`, `SrcTimeoutEarly` | `pkg/computelet/migration.go` `migrateSource` (Migrate, Transient retry, deadline) |
| `SrcWithdraw` | `answerWithdrawn` (pre-fix: NotStarted from GetMachine; `FixM3`: `CancelMigration(attempt, endpoint)` and its durable answer) |
| `SrcReport`, `SrcRecv`, `LoseResp` | `MigrationOf`, the call's answer, a lost answer |
| `ProvMigrate` | CH `pkg/runtime/migrate_source.go` `Migrate` (`FixM3`: tombstone and attempt checks under the machine's lock) |
| `ProvCancel`, `ProvAbort` | CH `CancelMigration` (pre-fix: acknowledged, applied later; `FixM3`: persisted, then answered) |
| `ProvRestart` | the source provider daemon restarts |
| `Forward` | CH `pkg/migration/relay.go` `runSource`: `freezeBounded`, `complete-forwarded`, Complete (`FixM2`: rewritten into `CompletePaused`) |
| `SendFails` | relay ends without `complete-forwarded` (`sendOutcome`: Failed, VMM thawed) |
| `CompleteArrives` | CH target receive-finished (`migrate_target.go` `recordReceive`; `FixM2`: paused, `ReceivedPaused` persisted, then acknowledged) |
| `OkArrives` | `complete-acked`, `complete-delivered`; the source exits |
| `LoseComplete`, `LoseOk` | stranded relay (`res.Stranded`), `unanswered` |
| `RollForward` | CH `pkg/runtime/rollforward.go` |
| `DeleteSourceMachine`, `DeleteTargetMachine` | `DeleteMachine` on the pruned or released copy |
| `Prepare` | `reconcileTarget`, `prepare` (once); new: the `PrepareMigration` gate |
| `ReportTargetReady` | new: `MigrationTargetReady` ([af] §4.8 Rules) |
| `PromoteNV` | `promote`: network, then volume |
| `IssuePromote`, `Gate` | `promote`: the §4.8 gate, journal intent, the runtime `Promote` call |
| `ApplyPromote`, `Resume`, `Observe` | the runtime `Promote` ([af] §4.22.2, the decision's promotion state machine) |
| `PromoteResp`, `PromoteRespLate`, `LosePromoteResp`, `PromoteTimeout`, `PromoteTimeoutEarly` | the call's answer, `Promoted`; an unanswered `Promote` stays open in the journal |
| `CompletionPending`, `Unresolved` | [af] §4.22.3 |
| `VmmDies`, `ReportLoss`, `CloseLost` | destination VMM death (the decision), M4 |
| `TgtProvRestart` | the target provider daemon restarts (the CH spike) |
| `PowerOn` | an ordinary power-on of a received copy (mutation only; refused by the fixed ERI) |
| `Requarantine`, `ClearQuarantine` | the scheduler's quarantine set and clear ([af] §4.17) |
| `ForeignAppears`, `Overcommit`, `OperatorRemovesForeign`, `OperatorResolvesJournal` | destination eligibility changes; `journal resolve` |
| `ReplaceDest`, `TargetLost` | the destination Host deleted and recreated ([af] §4.14); the destination host lost |

### WriterHandoff.tla

| Model action | Design ([af] §4.24, §4.25) |
|---|---|
| `Stage` | `Publish` of a `MIGRATION_TARGET` attachment and `Stage`: read-only caps, read-only map, dm-linear device |
| `SourceSuccess`, `Commit`, `RuntimePromote` | milestones 1, 2 and 4 |
| `Intent`, `BlAdd`, `BlApply`, `Verify`, `Revoke`, `BreakLock`, `Grant` | `VolumeRuntime.Promote` steps 1–5 (milestone 3) |
| `NodePromote` | `VolumePlugin.Promote`: map rw `-o exclusive`, dm swap |
| `NetPromote` | the network attachment's `Promote` |
| `Issue`, `Land`, `RemapWrite` | guest writes, delayed I/O, a remapped instance's writes |
| `Retire` | source retire: dm error table, unmap, the evidence |
| `Release`, `Reestablish`, `Expire` | release on evidence, durable obligations, an entry lapsing (expiry/renew only) |
| `OobRemove`, `Partition`/`Heal`, `ProviderDown`/`ProviderUp`, `Reboot`, `Reuse`, `Remap` | the faults: out-of-band removal, partition and reconnect, provider outage, host reboot, host reuse with a new incarnation, an old node mapping rw again |

Signed (`Handover = "signed"`): `Freeze`, `Success`, `Cancel` are the runtime's
migration; `Refuse`, `Flush`, `Unmap`, `Sign` the node plugin's Unstage;
`TakeStatement` the provider's Release; `LateRevoke` the deletion of the user;
`Intent` the deadline's Fence; `Learn`, `NotTheSource` and `Grant` the
`previous_writer` of the Promote's answer; `Decide` the gate in the target's
computelet; `ColdStart` central's recovery.

### AttachmentRelease.tla

| Model action | Design (attachment retirement) |
|---|---|
| `Publish`, `Authorize`, `Unpublish`, `Fence`, `Lift` | the provider's calls on `subject.Record` (`Acquire`, `Use`, `Release` with a tombstone) |
| `StageBegin`, `StageEnd`, `Refuse`, `Flush`, `Unmap`, `Sign` | the node plugin's Stage and Unstage, 1.3 |
| `Want`, `Leave`, `Cancel`, `Next1` | central's lifecycle, 3.1 |
| `Lost` | the lost host's Fence of an epoch, also one that is being released or deleted |

### VolumeClaims.tla

| Model action | Code |
|---|---|
| `Change` | the user adds or removes a Volume in `Machine.spec.volumes` |
| `Read`, `Take`, `Stop` | `instance.allocate`, `take` and the end of a pass on interruption or conflict |
| `Book`, `Give` | `instance.grantSubjects` writes the entry with `Records.Update` before applying the grant |
| `End`, `Forget` | the last grant is released and `Records.Settle` retires the subject |
| `SendClear`, `Clear` | `instance.releaseVolumes` checks the holder found by the index and `holderDone`, then `closeRecords` marks the assignments and the Volume is cleared. Both writes use an optimistic lock |

### LiveDisk.tla

| Model action | Code |
|---|---|
| `Give`, `Take`, `Elsewhere` | central: `Machine.spec.volumes`, the Volume's holder and its next epoch (`controllers/instance`); the cell's record (`celllifecycle`) |
| `Stage`, `Unstage` | the computelet's `stage` and `releaseVolume` |
| `Call`, `Answer`, `Detach` | the computelet's `plug` and `releaseRemovedVolumes`, with the journal. `Call` for a guest that runs is new |
| `Land`, `Record`, `Eject` | the machine runtime: the VMM has the disk, the record has it, the guest let go |
| `Ask`, `Check`, `Start`, `Move` | a live move of the cell or of central; `Check` is `migrateSource` with `disksDiffer` |
| `Lost`, `Fence`, `Back`, `Delete`, `Gone` | the Fence of what the record has; the host that returns; `DeleteMachine` |

### ByBinding.tla

| Model action | Volume provider |
|---|---|
| `Authorize`, `Promote` | `AuthorizeHost`: the binding and its address go on record, then the credential out; the target's promotion |
| `Release` | `Unpublish`, or the first half of a rebind, on the host's word |
| `Fence`, `Add`, `ReadBack` | the Fence of one volume, for a host that is lost or works; the entry at the backend, and the read before the answer |
| `Collide`, `CollisionEnds` | the entry of another volume's attachment that drew the same address |
| `Stage`, `Say`, `Reboot` | the node plugin's Stage and its statements; the host's restart, with its record on disk or without |
| `Forget` | the cell's API restored from a backup |

### TicketRule.tla

`blockend.go` of Ceph's provider, on a branch and not released yet.

| Model action | Ceph's provider |
|---|---|
| `Owe`, `Add`, `Seen`, `Answer`, `EndUser` | the Fence as it is (`entries.go`, `cut`). "kept" is a user with only `ExcludedCaps` |
| `Take`, `FOwe` to `FSave` | the Fence in its steps: `withLock`, `block`, `locked.held`, `revokeUsers`, and the record's save |
| `GMark` to `GUnmark` | `reissue` of a repeated AuthorizeHost, and `Promote`: `RaisePending`, `checkNotEnded`, `setCaps`, and the undo of a grant that is refused after all |
| `Idler` | a host of the kept user that logs in to hear that it is excluded |
| `ReadN`, `WriteN` | one `auth dump-keys`: the user is gone or has only `ExcludedCaps`, and the highest secret of the OSDs' tickets; onto the obligation (`noteSecrets`) |
| `Begin` | another `auth dump-keys`: every secret is N + 2 or above; if all are below N, `ReadN` again |
| `NewKey`, `Login` | a new user for each pass, its key in memory only, and a new connection to the cluster with it. To a monitor of before, an unknown user is what an unknown key is |
| `Look` | over that connection, `messenger dump` of both messengers that take a client to every OSD of the map: no connection of the user, in any of its lists. No answer, or a refusal, ends the pass |
| `EndKept` | `auth rm` of the attachment's users |
| `Release` | the release of the obligation, and the end of the entry with the last one (`releaseProven`) |
| `Drop` | the process dies, or gives the pass up |

### PlannedMove.tla

| Model action | Design (plan, section 10) |
|---|---|
| `Start`, `Place` | central makes the next instance, with `spec.reservation`; the schedulers give it a cell and a host |
| `Proceed` | the move from `Preparing` to `Stopping` (offline) or `Migrating` (live: the reservation goes, a target's grants come) |
| `GiveUp`, `DropNext`, `RolledBack` | the rollback: the next instance goes, then the attempt ends |
| `Stop`, `Release`, `LetGo` | the guest stops; the cell's record says that the epoch is released; the old host lets go, or its epoch is fenced |
| `Advance`, `Grant`, `Run` | `status.epoch` becomes the next instance's, which loses its reservation and gets its grants |
| `Transfer` | the live migration |
| `Recover` | the recovery of a lost host, unchanged |

### PlannedMoveCells.tla

| Model action | Design (plan, section 10, "A move to another cell") |
|---|---|
| `Start` | the cell's `NoPlaceInCell`; central starts an attempt and makes a reserved instance beside the assignment |
| `ChooseCell`, `PlaceRsv` | central's scheduler gives it a cell, that cell's scheduler a host |
| `Stop`, `EndLoan`, `Revoked` | the assignment is powered off; `Revoking`; `Revoked` once the cell has nothing left |
| `Lend` | the assignment of the next range, for the cell of the reservation |
| `PlaceRun`, `Arrived` | the first execution takes the reserved host; then the reservation goes |
| `GiveUp`, `RolledBack` | the rollback, only until the loan is ended |
| `Fence` | the range of a lost cell is fenced |
| `Deliver*`, `Drop*`, `Tell*` | the agent of a cell, in each direction |

### CellLive.tla

| Model action | Design (plan, section 10, "Live inside a cell") |
|---|---|
| `Reserve`, `DropHeld` | the execution of the next epoch, which only holds a place |
| `Begin` | the cell's record names the target's epoch. From then on that is used up |
| `Grant`, `Arrives` | the target's grants, and the provider's calls: Commit and AuthorizeHost as a migration target |
| `Send`, `Leave`, `Stay`, `Say` | the source is handed the endpoint; its host's durable word on the attempt |
| `SwitchOver`, `EndSource`, `Resume` | the record's epoch becomes the target's; the promotion, once the source let go; the guest goes on |
| `Back`, `End` | the attempt is given up, and ends on the word that the guest stayed |
| `Freeze`, `Fence`, `Advance` | the loss of the host that runs the VM, unchanged |
| `Revoke`, `EndLoan` | central takes the loan back |

### HostLost.tla

| Model action | Design ([af] §4.21; plan B B7.4b.17) |
|---|---|
| `Renew`, `Restart` | the computelet's Lease renewal and a new session's takeover; hvadmission refuses both on a marked Lease |
| `RecreateHost`, `TakeOver` | a cell admin recreates the Host; the new incarnation's first session takes the Lease |
| `Observe` | the hostwatch's read past its cache (step 3); a Lease already marked for the incarnation is completed |
| `Mark` | the lost-marker CAS at the resourceVersion seen unrenewed |
| `AdmitRead`, `Commit` | cellcontrollers' quorum read of the Lease, then the Host write with its `metadata.uid` precondition and the Host's version |
| `Return` | the refused host echoes the marker on its Host; it keeps its name and its guests |
| `Close`, `MakeFence`, `Enforce` | the closed record of an epoch with its reason, the Fence that follows it, its Complete |
| `Tell`, `LetGo` | the deletion of the copy in the cell; the computelet tears it down |
| `Place` | the cell scheduler binds another instance to the host |
| `DecideClear`, `DecideDrop` | the hostwatch clears Lost on the Host, then takes the marker from the Lease |
| `Crash` | a controller manager failover; `LandLate`: its last write arrives after it |

### Delegation.tla

| Model action | Design (M5 plan; contracts note) |
|---|---|
| `Issue`, `Activate`, `StartRevoke`, `Conclude` | an assignment with its ranges; Preparing, Active, Revoking, Revoked (contracts 2.1) |
| `AdmitActivate`, `LateActivate` | a write of `Active` by a deposed controller |
| `AddVolume`, `RemoveVolume`, `AddAgain` | a subject recorded on the assignment, then its base grant; its release, then the record; and once more with a range of its own (2.3, 2.5) |
| `RaiseFence` | an operator's order after a restore, up to the end the refusal names (10) |
| `Backup`, `Restore` | central's etcd restored to an earlier state |
| `DelegateLand`, `PublishLand`, `FenceLand`, `ReleaseLand`, `UnfenceLand` | central's calls at a backend (1.2) |
| `CellMay`, `Grantable`, `CellFence`, `CellAuthorize`, `CellReleaseLand` | a cell's calls (1.2; rule 8) |
| `Begin`, `Bind`, `Record`, `Unrecord`, `AuthLand`, `Start` | an execution in the cell: its record, grants, binding, authorization, start (5) |
| `Freeze`, `Unusable`, `CreateFence`, `CellFenceLand`, `Move` | `fenceReason` (also `BindingChanged`), the Fence object, its enforcement, `status.execution.epoch` + 1 (6) |
| `Admit`, `Commit` | a write of a deposed controller or scheduler of the cell |
| `CellFenceOver` | a Fence whose delegation is over at that backend, taken as done (2.5) |
| `CellRestore` | the cell's etcd restored |
| `RogueCall` | a faulty or hostile cell |

### SubjectRecord.tla

| Model action | Design (contracts note) |
|---|---|
| `Want`, `Record`, `Drop` | the spec; an entry of `status.delegation.subjects`, or of `status.execution.subjects` (2.1, 2.5, 6) |
| `Create`, `AdmitCreate`, `CommitCreate`, `Delete`, `LateDelete`, `RemoveFinalizer` | the grant object, its creates and deletes, `FinalizerDelegation` (2.5; rules 9, 11) |
| `Freeze`, `CreateFence`, `FenceLand`, `Advance` | `Revoking` or `fenceReason`, the Fence, the next assignment or execution |
| `CellAgentPhase` | the cell agent writes the phase onto the copy (rule 12) |
| `Send`, `PublishLand`, `Release`, `LateRelease` | the library's calls; the tombstone and the recorded end (1.2) |

### CellAnswers.tla

| Model action | Design (contracts note) |
|---|---|
| `Delegate`, `Release`, `Fence` | central's calls: `Delegate`, a release with `ends_delegation`, a Fence (1.2) |
| `Answer` | the table of a cell's call (1.2), with rule 13 |
| `Publish`, `Call` | a cell's `Publish` or `Commit`; its `Unpublish`, `Withdraw` or `Fence`, and the answers its library takes as done (2.5) |
| `Decide` | central's Fence up to the base of a prepared delegation |
| `DelegateNow`, `Ask`, `Resume` | a `Delegate` that is new to the record: at once, or once central said that the Machine exists |
| `Touch` | a call of central's that names no delegation makes a record |
| `Collect` | the record goes with its Machine (networks) |
