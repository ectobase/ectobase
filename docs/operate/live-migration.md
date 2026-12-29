---
title: "Live migration"
description: "Which moves can be live, how to turn that on, and why a live move is refused"
---

# Live migration

In a live move a VM changes its host while it runs, and keeps its memory. In an offline move it is stopped
and starts again elsewhere. Every installation can move VMs offline. This page says what a live move needs,
and what you see when one is refused.

!!! warning "Live migration is experimental and off by default"
    No combination of providers is qualified yet
    ([Known limitations](../get-started/status.md#known-limitations)). A check can still fail after a move starts.

## Turn it on

1. **At the storage.** For Ceph set `experimental-volume-writer-handoff: true` in the flags of the pool
   (`volumePools[].flags`).
2. **At the machine runtime.** For Cloud Hypervisor set `machineruntime.flags.disable-live-migration: false`.
   The hosts then need to reach each other at `machineruntime.migrationPort` (7461), at an address that their
   certificate `ectobase-migration-<host>` names (`migrationAddresses` in `cell.hosts`, else the storage
   addresses). The runtime advertises the node's IP.
3. **In the classes.** The MachineClass allows `Live` in `spec.migration.modes`, as one without the field
   does. The VolumeClass and the NetworkAttachmentClass have `liveMigration: true`.
4. **See that it is on.** The hosts have the label `runtime.ectobase.dev/live-migration=true`, and the pool
   has `writer-handoff` in its capabilities:

    ```sh
    kubectl --kubeconfig cell-a-admin.kubeconfig get hosts --show-labels
    kubectl --context central get volumepool ceph-a -o jsonpath='{.status.capabilities}'
    ```

Setting that label by hand does nothing: the host takes it off again if its runtime cannot migrate live.

## When a move can be live { #live-migration-capabilities }

For a move by central, look at the Machine's `Migration` condition. For a drain the cell handles
itself, look at `LocalRecovery` on the assignment. See [Where to look](machines.md#where-to-look).

A **live refusal** in the checks central makes before an attempt leaves a request for `Live`
`Blocked`. With `Auto`, central looks for a place offline if the class allows `Offline`.
Otherwise the move is `Blocked`. A wait for trust or room has a different outcome.

| What has to hold | Who checks it | What happens if it does not |
|---|---|---|
| The MachineClass allows `Live` in `spec.migration.modes`. Without a migration policy it allows both modes. | Central and the cell handling a drain | Live refusal. If the class allows neither mode, a host drain reports `LocalRecovery=False/AwaitingOperator`. |
| The guest runs. | Central checks the power and the instance state. | A stopped guest can move only `Offline`. For a `Paused` guest both `Auto` and `Live` are `Blocked`. See [a paused Machine](machines.md#a-machine-that-is-paused). |
| Both runtimes report `live-migration`, `migration-durable-cancellation` and `migration-paused-receive` as `"true"` under `eri.ectobase.dev/`. | Each computelet sets its Host's live label and checks the runtime before the calls. | Live refusal at the source. A host without the label cannot be a live target. |
| Each runtime has at least its cell's [confirmed CA bundle](#the-cas-that-the-hosts-need). | The computelet compares `status.trustNumber` with the cell's `status.trustConfirmed`. | A live-capable host that falls behind loses its live label and reports `Ready=False/TrustBehind`. |
| The source cell is `Connected` and `Trusted`. | Central checks before opening the live attempt and again before sending to another cell. | The Machine waits with `Migration=False/Queued` before the attempt. A later loss of trust delays sending the guest. |
| Both Hosts have the same nonempty `runtime.ectobase.dev/migration-group` label. | Each computelet derives the label from `eri.ectobase.dev/migration-group`. The cell scheduler compares labels. | No group at the source means a live refusal. A different group rules out that target. See [a missing group](#what-you-see-when-it-is-not-possible). |
| Both hosts give a guest the same CPU. For Cloud Hypervisor these must match: what KVM offers a guest (features, size of addresses, registers, saved state), the CPU's vendor, family, model and stepping, the hypervisor version, relay protocol and firmware. | The provider asks KVM when it starts, and makes its [group](https://cloud-hypervisor.ectobase.dev/how-it-works/live-migration/#migration-group) of the answers. | A difference separates the hosts. A new kernel or microcode does so only if KVM answers differently with it. A host whose own CPUs differ, or that cannot scale a guest's clock, has no group. Nor has one with another hypervisor version than the provider requires, or with a failed freezer check. |
| The target gives the VM the CPU and hypervisor that it was started with. | The provider of the source compares them before it sends anything. The host's label can be newer than the VM, after an update of the hypervisor for example. A new firmware or relay does not count: [what a VM keeps](https://cloud-hypervisor.ectobase.dev/how-it-works/live-migration/#kept). | The attempt fails and the VM runs on. After two of them `Auto` moves it offline if the class allows it. Otherwise it stays, with `LocalRecovery=False/AwaitingOperator` in a drain. Both say what the provider answered. After an offline move the VM has what its new host gives. A power off and on is not enough. |
| The target can give the guest the CPU features it needs. | On x86-64 with KVM, Cloud Hypervisor [compares CPU features](https://github.com/cloud-hypervisor/cloud-hypervisor/blob/v55.0/vmm/src/lib.rs#L1332-L1336) again on the receiving host. | If the check fails the target refuses the guest. The move cannot commit. Equal group labels alone do not guarantee that the guest can run there. |
| Each VolumeClass allows live moves and its pool supports `eri.ectobase.dev/volume-writer-handoff`. | The volume provider sets the grant's `status.liveMigration`. | Live refusal. Look for `ClassDisallows`, `ProviderLacksWriterHandoff` or `PoolUnknown` in `status.liveMigrationRefusal`. |
| Each NetworkAttachmentClass and the provider allow the transfer. | Central reads each grant's `spec.liveMigration` and `status.liveMigration`. | Live refusal naming the interface's grant and the class or provider. |
| The guest and the Machine have [the same disks](volumes.md#a-volume-grant-that-was-deleted-by-hand). Removed grants must go. | Central or the cell handling a drain checks `VolumeNotPlugged` and the grants. The computelet compares the disks before sending. | If only a new disk is missing, a live move can wait up to one minute from the creation of the newest volume grant. A host has 10 seconds to let go of a removed disk or interface. A mismatch that lasts longer rules out the live move. |
| The guest and the Machine have the same interfaces. | The computelet compares them and sets `InterfacesPlugged=False` on the instance while they differ. Central, or the cell handling a drain, reads it. The computelet compares them again before sending. | If a new interface is missing, a live move can wait up to one minute from the creation of the newest network grant. After that, a live refusal. The message of the condition says [what the interface waits for](machines.md#a-new-interface-that-the-vm-does-not-get). For one that was removed, wait until the guest lets go of the card, or switch the VM off and on. |
| The VM has at most as many volumes as the operator [lets move live](#limit-the-volumes). | Central, or the cell handling a drain | Live refusal naming both numbers. |
| The target has room and the right plugins and drivers. | The cell scheduler checks each candidate. | `HostScheduled=False` names what is missing. The source can keep running while the VM waits for a place. |
| The runtime can transfer this VM's devices. | Cloud Hypervisor's provider checks for `vhost-user-blk` during `PrepareMigration`. There is no general test for a device passed through from the host. | With such a disk the provider refuses to prepare the target. Its instance can show `Ready=False/Invalid`, and the attempt can time out and roll back. |

### Limit the volumes { #limit-the-volumes }

The guest stands still at the end of a live move while its disks change hands, and each disk makes that longer.
A VM with more than 8 volumes does not move live. In our measurements small VMs stood still for about 2 seconds with 8,
and for about 5 with 24. With `--live-migration-max-volumes` you choose another number, and 0 sets no limit. Give the same
number to `ectobase-controller-manager`, for moves between cells, and to `ectobase-cell-controller-manager`, for those
inside a cell.

A VM still gets every disk that you add. With more than the limit it moves offline, or not at all if its class allows
only live moves. With fewer again it can move live.

## What you see when it is not possible

A Machine whose VM runs says it before anybody asks for a move: `LiveMigratable=False`, and the message names every
reason. Without a reason the condition is not there, and neither is it with `evictionStrategy: External`. While a disk or
an interface comes or goes, the condition stays as it is.

**Central.** For a live refusal before the attempt, the Machine's `Migration` condition names the
reasons. For example, if the pool lacks writer handoff, the message names the volume attachment,
the pool and the missing capability. During an automatic offline attempt,
`status.migration.offlineReason` says why.

**A drain within the cell.** If the source has no group and the class allows only live moves,
the assignment can show `LocalRecovery=False/AwaitingOperator`. A Machine with
`evictionStrategy: External` needs its owner to act on a host drain. It does not move live to another cell.

**A failed attempt.** For the same source epoch, `Auto` can go offline after a target preparation timeout
or two counted transfer failures. The class still has to allow it. One refusal at the target does not by
itself count as a failed transfer. A request for `Live` never turns into an offline move.

**A missing group and a full host.** A cell draining a host checks the group when the scheduler finds no
place for the guest. If only the source has that group, the cell can look for an offline place immediately.
While it looks, the assignment says `LocalRecovery=False/WaitingForOfflineMove` and names the group.
If the cell has already asked central for a place, `NoPlaceInCell` stays until a host takes the VM.
If the class allows only live moves, the cell asks central for another cell and the VM runs on.

Central checks the migration groups in each cell's `status.hosts` when an automatic move gets its turn.
A host without a group reports the empty string. An omitted group is unknown. If a report is old,
incomplete or unavailable, or a peer exists but is full, the usual wait for placement still applies. These reports
can save a live attempt. The cell scheduler still checks every live target. The source keeps running until
there is a place for the VM.

[A planned move](machines.md#a-planned-move) says how to ask for a move, and what it waits for.

## The course of a live move { #live-migration-and-paused-receive }

1. The new host prepares, and its instance says `MigrationTargetReady=True`.
2. The old host sends the guest. The new one receives it **paused** (`MACHINE_STATE_PAUSED`), and says
   `MigrationTargetReady=True` with the reason `GuestReceived`.
3. The move is committed. The storage and the network then give the disks and the addresses to the new host.
4. The computelet there checks [its allocation](hosts.md#activation-needs-an-allocation), and tells the
   runtime to let the guest run (`Promote`). No other call starts a received guest: the runtime refuses it
   with `PROMOTION_REQUIRED`.

If something fails on the way, check what the old host reported before deciding where the guest is.

- **Before commit**, a target that becomes unfit or loses the guest reports `MigrationTargetReady=False`.
  Once the old host has been asked to send the guest, taking the move back needs its durable word that
  the guest stayed. If it reports success, the move goes on.
- **After commit**, a new host that lost the received guest asks for recovery with `RecoveryRequested=True`,
  reason `Terminated`, message `ExecutionStateLost`. The VM starts anew from its disks once the host lets go.
- **If the old host still has the guest paused**, see [a paused Machine](machines.md#a-machine-that-is-paused).

The memory survives only a transfer that succeeds. If the VM ends on the new host later, it starts anew like
any other.

## The CAs that the hosts need

The two hosts check each other's certificate against the CAs of all cells. The cell agent copies these into the
ConfigMap `ectobase-central-trust`, and each version has a number. The machine runtime says which number it
has, and the Host shows it as `status.trustNumber`.

The cell counts on a new version (`CellIdentity` `status.trustConfirmed`) once every host that can migrate
live has it, or ten minutes after it came. A host with an older one is then `Ready=False`, reason
`TrustBehind`, without the `live-migration` label. Nothing new starts there and nothing leaves it live, while
its VMs run on: [A host without the newest CAs](repair-host.md#a-host-without-the-newest-cas). A host whose
runtime cannot migrate live needs none of this.
