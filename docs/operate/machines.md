---
title: "Machines that wait"
description: "Moves, new places and deletion, and what a Machine that does not go on is waiting for"
---

# Machines that wait

This page is for a Machine that does not start, move, stop or go away, and for moving Machines on
purpose. **Most waits end by themselves, and a host that does not answer is cut off after ten minutes.**
Find your case in the table, read what the Machine waits for, and force something only if the
section says so.

| What you see | Read |
|---|---|
| `Migration=False` with `Queued`, `Stopping`, `RolledBack` or `RollingBack` | [A planned move](#a-planned-move) |
| you want a Machine in another place, or in a certain cell | [A new place for Machines](#a-new-place-for-machines) |
| `LiveMigratable=False` | [What a live move needs](live-migration.md#what-you-see-when-it-is-not-possible). The VM runs, and nothing is wrong with it |
| `NetworkChangePending=True` | [A network that waits for a move](#a-network-that-waits-for-a-move). The VM runs with the network that it had |
| `EvictionRequested=True`, or a drain that waits for a Machine with `evictionStrategy: External` | [Machines that their own controller replaces](#machines-that-their-own-controller-replaces) |
| `Recovery=False/Releasing`, or a message that waits for a host "to let go" | [A Machine that waits for its last host to let go](#a-machine-that-waits-for-its-last-host-to-let-go) |
| `StopOverdue=True` on a MachineInstance | [A VM that is only powered off](#a-vm-that-is-only-powered-off) |
| `LastWritesMissing` on a Volume or as an event, or the reason `ReleaseUnsure` | [A host that is not sure of the last writes](#a-host-that-is-not-sure-of-the-last-writes) |
| `Pending` with `HostScheduled=False/Unschedulable`, or `Recovery=False/BackingOff` with `NoRoom` | [A Machine that has no place](#a-delegated-machine-that-has-no-place) |
| `LocalRecovery=False` on a MachineInstance | [A Machine that waits in its cell](#a-delegated-machine-that-waits-in-its-cell) |
| the state is `Terminated` after a power off, and stays so | [A Machine whose power off had to be forced](#a-machine-whose-power-off-had-to-be-forced) |
| a Machine that is being deleted and does not go | [Deleting a Machine](#deleting-a-machine) |
| the state is `Paused` | [A Machine that is Paused](#a-machine-that-is-paused) |
| `VolumesReady=False` or `VolumesAuthorized=False` | [Volumes that wait](volumes.md) |
| `Recovery=False` with `Fencing` or `FenceFailed` | [Recovery and fences](fences.md) |
| `Recovery=False/HostsLost` | [Many hosts lost at once](remove-host.md#many-hosts-lost-at-once) |
| `Recovery=False/AwaitingExclusion` | [A lost cell](lost-cell.md) |

## Where to look

`ectoctl -n <namespace> status <machine>` says what a Machine waits for, with the conditions that this page
is about ([Use ectoctl](../get-started/ectoctl.md)). They are in two objects in central. A Machine runs in
*epochs*: each run on a host has a number of its own.

```sh
kubectl -n <namespace> get machine <machine> -o yaml

epoch=$(kubectl -n <namespace> get machine <machine> -o jsonpath='{.status.epoch}')
kubectl -n <namespace> get machineinstance <machine>.e$epoch -o yaml
```

- **The Machine** has the conditions `Recovery` (its old run is being ended, or cut off) and
  `Migration` (central moves it).
- **Its MachineInstance** is the *assignment*: it gives the Machine to a cell. The cell
  starts, moves and recovers the Machine by itself, and says in the condition `LocalRecovery` what it
  waits for. **A move by the cell shows only there.** The Machine has no `Migration` condition for it.

This lists every Machine that waits for something in its cell:

```sh
kubectl get machineinstances -A -o json | jq -r '.items[] | .metadata as $m | .status.conditions[]?
  | select(.type == "LocalRecovery" and .status == "False")
  | "\($m.namespace)/\($m.name): \(.reason): \(.message)"'
```

## A planned move

A Machine moves because its host is drained (`spec.drain` of the Host), or because somebody asks for
it. In a drain its cell moves it to another host of the cell. Central moves it if the cell has no place
for it, or if you ask with an annotation. It then goes to any cell that takes it, which can be its own
again. The course is the same, live or offline:

1. The next instance is made first (`<machine>.e<next epoch>`). It only holds a place on a host with
    room. `spec.reservation` says what its network and storage will need, and nothing is granted to
    it yet.

2. Once it has a host, the old one is stopped (offline), or its memory is sent (live).
3. The new one gets its network and its volumes, and runs.

A move by central is over when `Migration` is `True/Succeeded`. A move by the cell is over when
`status.host` of the Machine names another host.

### What a move waits for

| `Migration=False` | Meaning | What to do |
|---|---|---|
| `Queued`, "N Machines of cell C leave a draining host already" or "looked for a place longer ago" | It waits for its turn | Nothing. If it takes long, [find the Machine that holds the turn](#a-drain-that-does-not-go-on) |
| `Queued`, "waiting to move live" | The Machine is to go to another cell, and its own is not `Connected`, or not `Trusted`: then the hosts of other cells may not know the CA of its hosts | It starts by itself once both conditions of the ComputeCell are `True` |
| `RolledBack`, "no place for the target" | No host has room. The VM was not touched. The message has the reason of the last cell that was asked | In a drain it is tried again by itself, and the others get their turns meanwhile. Make room, or end the drain |
| `Stopping` | The old VM is being shut down | Nothing: [it ends by itself](#a-machine-that-waits-for-its-last-host-to-let-go) |
| `RollingBack` | Central takes back what it prepared | Nothing, except in [one case](#a-live-move-to-a-cell-that-is-lost) |
| `Blocked` | It cannot move in this way. The message says why | Depends on the message. See also [Paused](#a-machine-that-is-paused) and [External](#machines-that-their-own-controller-replaces) |

What happens if something fails on the way:

- **The host of the new instance is lost while the old one is being stopped:** the move is taken back
  and the old one is powered on again. If the old one is released already, the Machine gets another
  place at a new epoch. `Migration` names the lost host and that epoch.
- **The cell of the new instance is disconnected before the old one is released:** the move is taken
  back as well.
- **The Machine's cell is cut off while the target is being made ready in another cell:** the guest
  stays where it is, and the message of `Migration` says so. The time limit of the attempt still
  counts. A move inside the cell goes on.
- **Central goes away while an offline move to another cell is `Stopping`:** the VM stays off for as
  long as that lasts, although `spec.power` says `On`. The old cell cannot tell this stop from the
  user's, so there is nothing to do in the cell. Bring central back: the move goes on, and the VM
  starts at its new place, or at the old one if the move is given up. A move inside the cell does
  not need central.

### A network that waits for a move

**You see** `NetworkChangePending=True` on a Machine. Its user named another network for an interface
(`attachment.ref`), and the VM keeps the old one, as a change would cut it off while it runs. **The VM gets
the new one with its next offline move**, which may be to its own cell:

```sh
ectoctl -n <namespace> move <machine> --to <cell>
```

A power cycle, a drained host, a lost host and a live move change nothing. To drop the change, name the old
network again. If the new interface of a running VM was given a wrong network, it can also be removed and
added again.

A VM that never ran does not wait: it starts anew with the network that the user names.

### A new interface that the VM does not get

**You see** `InterfacesPlugged=False` with the reason `InterfaceNotPlugged` on the VM's instance. The user added an
interface while the VM ran, and the VM does not have it yet. The VM runs on without it and stays `Ready`. It
moves live again once it has the interface, or offline at any time. The message says what the interface waits for:

| The message says | What to do |
|---|---|
| its grant is not Ready | look at the conditions of the NetworkAttachment. The network provider has not accepted it, or its host has no [free slot](repair-host.md#nic-slots-of-interfaces-added-to-a-running-instance) |
| a plugin is missing or refuses it | look at the network plugin on the host |
| the runtime did not answer | nothing. The host repeats the call until it is answered |
| the runtime has no room | the VM has too many devices. Remove a disk or an interface |
| it arrives with the next power cycle | switch the VM off and on. This machine runtime cannot plug a card into a VM that runs |

An interface that the user removes again holds nothing any more. A VM that is off does not start without an
interface that it names.

### A disk or interface that the guest does not see

The VM has the new device, yet the guest might have missed it. On a runtime that can observe a guest driver,
`ectoctl status` can say under **Also** that the host has yet to see that driver activate the device.
Look for `GuestActivationNotObserved` in the JSON report and for `status.guestActivationPending`
on the Machine. A VM with a new disk and a new card could show the following.

```yaml
guestActivationPending:
  observedGeneration: 3
  executionEpoch: 2
  observedAt: "2026-07-14T09:32:10Z"
  volumes: [data]
  interfaces: [eth1]
```

The runtime waits at least 30 seconds after plugging a device into a running VM before reporting that it
has yet to see the driver activate it. The guest might already use the device. Check inside the guest first.
For a [disk](volumes.md), look for its serial number. For a card, check its MAC address. If a device is missing,
check the driver and ask the guest to scan for devices. If needed, plan a restart. **Do not remove and add a disk
again to make it appear.** The guest could be writing to it.

This hint changes neither readiness nor whether a disk is attached. It holds up no move, drain or removal.
It goes away once the runtime sees activation or loses track of the device. A runtime that cannot tell
gives no hint. Silence gives no assurance that the guest can use the device.

A host refreshes a standing observation on its usual checks, at most once a minute. Readers of the API
should ignore it after five minutes, if its generation or execution epoch no longer matches the Machine,
if the cell has given the Machine back, or while the cell is out of touch. A move can change the execution
without changing the generation.

### A drain that does not go on

How many Machines leave drained hosts at the same time is limited, for the cell and not for each
host. Two drained hosts of a cell share the limit. There are two of them, and both are 1 by default:

| Flag | Counts |
|---|---|
| `--drain-concurrency` of `ectobase-cell-controller-manager` | the moves that the cell makes |
| `--drain-concurrency` of `ectobase-controller-manager` | the moves that central makes because the cell has no place |

Each Machine takes room twice while it moves, so a higher value needs more free room.

Some Machines cannot move for now. `Drained=False` on the Host names up to ten of them and says why:

- `NoPlaceInCell`: no other host of the cell takes the VM. The cell looks again by itself, and asks
  central for a place in another cell. If no host of the same
  [migration group](live-migration.md#live-migration-capabilities) can take the guest, the cell
  looks for room to move it offline.
- `AwaitingOperator` means the [guest is paused](#a-machine-that-is-paused).

You can also end the drain. The VMs run on where they are.

A guest that shuts down slowly keeps its turn. It is cut off after 10 minutes at the latest, so a
drain gets past it by itself. To find the Machine that holds the turn:

- **By the cell:** list the `LocalRecovery` conditions as [above](#where-to-look). Look for
  `WaitingForOfflineMove`, `Stopping`, `Releasing` or `NoPlaceInCell`. A Machine that waits for its turn says nothing.
- **By central:** look for a Machine of the cell whose `Migration` is `Stopping`. A `Queued`
  message gives no names, as a tenant reads it and the others may be another tenant's.

    ```sh
    kubectl get machines -A -o json | jq -r '.items[] | .metadata as $m | .status.conditions[]?
      | select(.type == "Migration" and .reason == "Stopping")
      | "\($m.namespace)/\($m.name): \(.message)"'
    ```

The message names the host and what that still has. Wait for it, look at that host, or end the drain
of the host (`spec.drain: false`). Ending the drain works until the epoch is released, and powers the
VM on again.

### A live move to a cell that is lost

If a Machine is to go live to a cell that is lost before the guest was sent, it runs on where it is,
and central takes back what it prepared. There is nothing to confirm. Central tells each provider
that nobody took over (`spec.delegation.withdrawn` of the grant), and the provider refuses if
somebody did. So this cannot take the disk or the network from a VM that runs in the other cell.

Two cases need you:

- **`Migration` stays `RollingBack`, and the message says that the lost cell "has the Machine".** A
  provider refused (`DelegationTakenOver` on the volume grant). Central cuts nobody off then. Make
  sure that nothing of the lost cell runs, and
  [confirm its exclusion](lost-cell.md#the-cell-failed-confirm-its-exclusion-recover-then-readmit).
  The volume is then taken from both cells, and the Machine starts anew. If the cell comes back
  instead, central has it let go, and the Machine starts anew as well.
- **The Machine's own cell is lost as well.** Its next start may then wait for the exclusion of both
  cells. `Recovery` names the cell that is still open.

## A new place for Machines

**One VM** goes to a certain cell, or to another host of its own, with `ectoctl move`. It is offline, or live
with `--live`. It narrows `spec.cellSelector` for the time of the move, and puts it back afterwards:

```sh
ectoctl -n <namespace> move <name> --to <cell>
```

**Many Machines** move with an annotation, as below. No order names a host: to get a VM off a certain
host, drain that host. All commands here are for central.

1. **To send the Machines to a certain cell**, first let `spec.cellSelector` allow only that cell.
    Nothing moves by that alone. Else skip this step.

    ```sh
    kubectl -n <namespace> patch machine <name> --type merge \
      -p '{"spec":{"cellSelector":{"matchLabels":{"<label>":"<value of that cell>"}}}}'
    ```

2. **Ask for the new place.** One command does as many Machines as the label selector names:

    ```sh
    kubectl -n <namespace> annotate machines -l <selector> \
      compute.ectobase.dev/reschedule="$(date +%s)" --overwrite
    ```

    All of them move at once, and each takes room twice meanwhile. Choose a selector that fits the
    room that is left.

3. **Look at the result.** `status.reschedule` shows the value that was seen last, and the epoch that
    it asks to leave. The move is over when the Machine is `Running` and its `status.executionEpoch` is
    higher than that.

4. If you changed the selector, widen it again. It also counts for a later recovery.

What the annotation does:

- The value is any text. Each value asks once, for the place that the Machine has then. A Machine
  moves once, however long the annotation stays, and a new value asks again. A value that a Machine
  was created with asks for nothing.
- A Machine whose host works makes a [planned move](#a-planned-move): live if it can, and without a
  time limit for finding a place. If it cannot leave, nothing forces it, and a host that works is
  never cut off by this order alone.
- If the cells hold the recovery back because
  [many hosts are lost](remove-host.md#many-hosts-lost-at-once), a new value is your go-ahead.
- It takes the RBAC verb `recover` on `machines` ([Access rights](rbac.md)).

To choose between live and offline, name the current epoch instead:
`compute.ectobase.dev/migrate=<status.epoch>`, with `compute.ectobase.dev/migrate-mode` set to
`Live`, `Offline` or `Auto` (the default). Remove `migrate` before the switchover to cancel the move. That is
what `ectoctl move` does, and with `--dry-run` it prints the commands.

## Machines that their own controller replaces

The VMs of a tenant's Kubernetes cluster are better replaced than moved: their controller adds a
node, drains the old one inside the cluster and deletes its Machine. Give such Machines
`spec.evictionStrategy: External`. It can be changed at any time.

It concerns planned drains only. The VM runs on, and **the drain waits for the controller, without a
limit**:

| What you see | Meaning |
|---|---|
| `EvictionRequested=True/HostDrain` | The host is drained. No place is held for the Machine, and it takes no turn from the others (`--drain-concurrency`). Its controller makes a replacement and deletes it |
| `EvictionRequested=True/CellDrain` | The cell is drained (`spec.lifecycle: Draining`). Nothing else in a drained cell moves by itself either |
| the condition is gone | The drain was taken back, or the Machine runs elsewhere |

Before acting, read the Machine again. Check its UID, that it still asks for
`External` and that the condition's `observedGeneration` matches a positive
`metadata.generation`. Changing the spec advances the generation. Writing a label or
the status leaves it alone. A missing or zero generation cannot tell you which spec
the controller saw. Even a match can be out of date about the host or cell. Check
where the Machine runs and whether that drain is still in effect.

If nobody answers:

1. Find the Machines that the drain waits for. `Drained=False` on the Host names up to ten of them.
    For a cell, list candidates by their last reported condition and check each as above.

    ```sh
    kubectl get machines -A -o json | jq -r '.items[] | select(any(.status.conditions[]?;
      .type=="EvictionRequested" and .status=="True")) | "\(.metadata.namespace)/\(.metadata.name)"'
    ```

2. Repair the controller. To go on without it, have the Machine moved with
    [`compute.ectobase.dev/reschedule`](#a-new-place-for-machines).

Such a Machine is never moved live, whoever asks: `reschedule`, and `migrate` in the mode `Auto`, move
it offline, and `migrate-mode: Live` shows `Migration=False/Blocked`. If its host or its cell is lost,
or its host does not let go, it recovers like any other Machine.

## A Machine that waits for its last host to let go

**You see** one of these. Each names the host, and what it still has:

- `LocalRecovery=False/Stopping` or `Releasing` on the assignment, with "waiting for host … to let go
  of …" or "waits for its guest on host … to stop";
- `Recovery=False/Releasing` on the Machine;
- `Migration=False/Stopping` for a move by central.

**It means** that a run has ended whose host is alive: an offline move, a VM that terminated, a changed
network binding, or a deleted Machine. That host stops the VM and deletes what it had of it. The
Machine goes on once the host let go of everything.

**It ends by itself**, in one of these ways:

| What the host does | What happens |
|---|---|
| it lets go | The Machine goes on |
| it is declared `Lost` | The run is cut off by a Fence |
| it lets go, but [does not know whether every write arrived](#a-host-that-is-not-sure-of-the-last-writes) | The run is cut off by a Fence |
| it is alive and does not do its part within 10 minutes (`--release-timeout`) | The cell cuts the run off, at the storage and at the network. `LocalRecovery` says at what time |

The host has the 10 minutes to stop the VM, counted from the order to stop, and once more to let go
of the rest after the VM is off. The times count anew when the cell controller manager starts, as the
cell's API may have been away before that.

**After a cut, look at the host.** The last writes [may be
missing](#a-host-that-is-not-sure-of-the-last-writes), as after the loss of a host. The old VM may
even still run there: it reaches neither its disks nor its network any more. Look at the host's
computelet and at the plugin of the volume or interface, or restart the host.

To go back instead of waiting: an offline move can be taken back until its guest is off (remove its
annotations, or end the drain). After that the end is final.

To wait for nothing, [order the recovery of the epoch](#order-the-recovery-of-an-epoch). That works
for a Machine that is being deleted too.

### The one wait without a limit

A storage that can only cut off whole hosts, by their addresses, cannot tell whether a host that is
alive still writes. The Machine then says that the host "is alive and has not let go, so the VM may
still run there". It goes on by itself once the host lets go.

1. Look at the host's computelet and its plugins, or restart the host.
2. If you switched the host off, [say so on the
    Fence](remove-host.md#confirming-that-a-lost-host-is-off) that the message names.

### Two time limits, and why their order matters

1. **The grace period of the guest** belongs to the runtime provider. The one for Cloud Hypervisor
    presses the power button, waits for `--graceful-stop-timeout` (60 seconds), and then ends the VM
    by force.

2. **The limit of the host** belongs to ectobase: `--release-timeout` of the cell controller manager
    (10 minutes, `0` is no limit; [flags](../how-it-works/cell.md#the-flags-of-the-scheduler-and-the-controller-manager)). It is for a host that is alive,
    but whose hard stop does not work either.

Keep the first well below the second. Else healthy hosts are cut off from VMs that were still
shutting down, and their last writes may be missing.

### A VM that is only powered off

A Machine that its user powers off (`spec.power: "Off"`) keeps its host and its epoch, and nothing
waits for it. So nobody is cut off, however long that takes. After the 10 minutes the assignment says
`StopOverdue=True`, "host … was told to stop the VM, and has not within 10m0s". Look at that host.

If the Machine is then moved or deleted, or its host is drained and another one has a place for it,
its host has had its time, and the epoch is cut off at once.

## Order the recovery of an epoch

This cuts a Machine's present run off, whatever its host does, and starts the Machine again from its
volumes at the next epoch. A Machine that is being deleted goes instead. Use it when a wait does not
end, or when you cannot wait for it.

!!! danger "It can cost the last writes"

    The guest is not shut down first. What it has not written to its volumes is lost, and writes that
    it was told are done may be missing. Order it only if you accept that, or if the VM does not run
    any more. It is safe against a second writer: the next run starts only after the storage and the
    network cut the old one off.

1. Read the Machine's conditions. If they say when the wait ends by itself, prefer to wait.
2. Order it. `ectoctl` asks whether you accept the loss, and waits until the Machine runs again:

    ```sh
    ectoctl -n <namespace> recover <machine>
    ```

    With `kubectl`, name the epoch that the *Machine* has. The cell's message may begin with a higher
    number, which is the epoch that the cell runs. That one does nothing here.

    ```sh
    epoch=$(kubectl -n <namespace> get machine <machine> -o jsonpath='{.status.epoch}')
    kubectl -n <namespace> annotate machine <machine> --overwrite compute.ectobase.dev/recover=$epoch
    ```

3. Watch `Recovery`. It is `False/Fencing` until every provider confirmed the cut, and `True/Recovered`
    once the Machine runs again. If the host is lost, the message may
    [ask whether it is off](remove-host.md#confirming-that-a-lost-host-is-off): this order does not
    answer that.

The annotation can stay: it is ignored once `status.epoch` is higher. It takes the verb `recover` on
`machines` ([Access rights](rbac.md)). While the Machine's cell is `Lost` it does nothing
([A lost cell](lost-cell.md)).

## A host that is not sure of the last writes

**You see** the condition `LastWritesMissing=True` on a Volume, and once a Warning event of the same
name on its Machine (Kubernetes keeps it for an hour by default). The message names the Volume's
epoch, the Machine and the host. Meanwhile a Fence or a grant may show the reason `ReleaseUnsure`.

**It means** that writes that the guest was told are done may be missing in the volume. The volume
plugin let go, but does not know whether every write arrived, for example because the last flush
failed. Or the host was cut off before it could say anything. Nobody will ever know more.

**The Machine goes on by itself**, whether it moved, ended, or is being deleted:

1. Once the host let go of the rest too, its old run is cut off with a Fence of the reason
    `ReleaseUnsure`. So no late write can come any more. The host stays in service. While the Fence
    waits for a backend, the Machine waits as well.

2. The VM starts from its volumes, after a move at the place that it was moving to. If that is gone,
    it gets another. A live migration has failed then: the guest's memory is not used. A deleted
    Machine goes.

**What you do** is check the data. Nothing waits for it, and the Machine runs meanwhile.

1. Find the Volumes. A Volume also says it if its Machine was deleted:

    ```sh
    kubectl get volumes -A -o json | jq -r '.items[] | select(any(.status.conditions[]?; .type == "LastWritesMissing"))
      | "\(.metadata.namespace)/\(.metadata.name): \(.status.conditions[] | select(.type == "LastWritesMissing").message)"'
    ```

2. Check the guest's data, and look on the host why the flush failed.
3. Acknowledge the epoch that the message names:

    ```sh
    kubectl -n <namespace> annotate volume <name> --overwrite \
      storage.ectobase.dev/missing-writes-acknowledged=<epoch>
    ```

The condition then goes. It comes back only for a later epoch.

The Machine itself says how it went on:

| What happened | Where it shows |
|---|---|
| an offline move between cells | in the message of `Migration`, which is `Succeeded` or, if the VM got another place, `RolledBack` |
| a live move between cells | `Migration=False/RolledBack`, though the VM runs where it moved to |
| a move or a VM that ended, inside the cell | in the message of `Recovery=True/Recovered`, and as `LocalRecovery=True/ReleaseUnsure` on the assignment |
| a live move that dropped the guest's memory | `LocalRecovery=True/MemoryDropped` on the assignment |

Special cases:

- **Central is away.** The cell keeps the word for it, also of a Machine that is deleted meanwhile:
  the copy of its assignment stays in the cell until central knows.
- **A volume that was detached from a VM that runs on** stays with that VM until its next start
  ([Volumes](volumes.md#a-volume-that-its-last-host-did-not-let-go-of)).
- **A live migration does not wait 10 minutes for a silent host**, as its guest stands still. The
  volume provider cuts the old host off once it has let go of no volume of the VM for
  `--handover-deadline` (5 seconds; [Release statements](certificates.md#release-statements)). A host
  that lets go of many volumes one after the other is not silent. In a move to another cell, the cell
  that the Machine leaves does the same after 5 seconds. For an interface the host has the 10 minutes. The old
  grant in the cell shows `Ready=False/ReleaseUnsure` and stays until its host lets go. Until then a
  drain of that host does not end: look at its volume plugin, or restart the host.
- **The last epoch of a cell's range.** A cell has 1000 epochs for a Machine, and cannot cut off the
  last one. `LocalEpochsAvailable=False/LocalEpochsUsedUp` says so. If the host of that one is not
  sure, [order the recovery](#order-the-recovery-of-an-epoch).

## A Machine that has no place { #a-delegated-machine-that-has-no-place }

**You see** a Machine that stays `Pending`. **It starts by itself** as soon as a cell has room for it.
If the cell that has it finds no healthy host with room, it gives the Machine back at once, and central
places it in another one.

| What you see | Meaning | What to do |
|---|---|---|
| `HostScheduled=False/Unschedulable` | No cell has room. The message says what ruled each cell out | Make room in any of them, or let the Machine's `spec.cellSelector` allow more cells |
| `LocalRecovery=False/CentralUnavailable` on the assignment in the cell | The cell has no room, and cannot give the Machine back, as it does not reach central's ectobase API or its agent is down | Bring central or the cell agent back, or make room on a host of the cell |
| `Recovery=False/BackingOff` with `NoRoom` in the message | Central counts room in cells that do not take the Machine | See below |

For `BackingOff` with `NoRoom`, look at the hosts of the cells: the plugin of the Machine's volume may
fail or be missing there (`VolumePluginsReady` of the `Host`s), or they have no room for its local
ephemeral disk. Once that is well, the VM starts when the wait ends, at most 5 minutes later. To have
it at once, [order the recovery of its epoch](#order-the-recovery-of-an-epoch). Nothing is lost by that,
as the Machine does not run.

## A Machine that waits in its cell { #a-delegated-machine-that-waits-in-its-cell }

**You see** `LocalRecovery=False` on the [assignment](#where-to-look). Its message says what the cell
waits for. **Most reasons end by themselves.** All of them are in the table of
[A cell and its processes](../how-it-works/cell.md#what-a-waiting-machine-says). These can stay:

| Reason | What it means, and what to do |
|---|---|
| `NoPlaceInCell` | The host is drained, and no other host of the cell takes the Machine. Its VM runs on. A cell usually waits about 30 seconds for room. If [no other host has its group](live-migration.md), it can look for an offline place at once. Central looks in other cells, one VM at a time, usually for about 30 seconds each. If none has a place, the Machine says `Migration=False/RolledBack`. Check which cells its selector allows, make room, or end the drain |
| `Stopping` | The guest does not stop. The cell cuts it off after 10 minutes. To be faster, shut it down from inside. Or end the drain: until the epoch is released, that powers the VM on again |
| `Releasing` | The host does not let go. The cell cuts it off after 10 minutes. Look at the host's computelet, and at the plugin of the volume or interface that the message names |
| `AwaitingOperator` | The Machine is to leave a drained host but its guest is paused. See [a paused Machine](#a-machine-that-is-paused) before you decide how to recover it |
| `InUse` | A backend has an earlier holder on record that the cell does not know, or whose host does not answer. See below |
| `DelegationEnded` | A backend has ended the cell's right to a volume or interface, and central knows nothing of it. The VM is down. [Order the recovery](#order-the-recovery-of-an-epoch) |

**`InUse`** can follow a restore of the cell's etcd: a restored record may lag behind what the cell had
done. The backend refuses the new holder until the old one is gone, so there are never two writers. If
it does not end, [order the recovery](#order-the-recovery-of-an-epoch). There is one exception. If the
message says only "another holder has not let go of", with an epoch above the cell's range, that holder
is the target of a live move to another cell that was given up. Its host lets go of it, or central ends
it if that cell is `Lost`. If only that host is lost, it ends once the host is back, and an order to
recover the Machine does not help.

**`DelegationEnded`** should not happen. One way is known: a live move to another cell was given up,
that cell took the Machine over all the same, and it let go again before central looked. `Migration`
then says `RolledBack`.

An order to recover cuts off everything the cell was given for the Machine, and central starts it with a
new range of epochs.

!!! note "To take a disk away, change the Machine"

    Deleting only the central VolumeAttachment of a running Machine does not unplug the disk, as the
    cell cannot tell that from the start of a whole deletion. Take the volume out of the Machine
    instead, or power the Machine off: the host then lets the grant go.

## A Machine whose power off had to be forced

**You see** a Machine that was powered off, is `Pending` for a while and then `Terminated`, and stays
off.

**It means** that neither the guest nor the storage answered, so the runtime ended the machine's
process. `Pending` lasts until that is certain. **Nothing is wrong with the Machine**, and there is
nothing to repair.

That machine does not start again. The next power-on releases its epoch and starts the Machine at the
next one. While the guest still runs, powering the Machine on again takes the power off back.

## Deleting a Machine

The volumes outlive the Machine, so its guest is shut down first, as for an offline move. **You see**
`Recovery=False/Releasing` meanwhile, with the cell's word on what it waits for, and
`LocalRecovery=False/Stopping` on the assignment until the guest is off.

**It ends by itself.** A guest that does not react to the power button costs the runtime's grace period,
60 seconds by default, and is then ended. A host that does not answer is
[cut off after 10 minutes](#a-machine-that-waits-for-its-last-host-to-let-go). Nothing is waited for
when the guest is off already or was never started, when its host or cell is lost, or when you
[order the recovery of the epoch](#order-the-recovery-of-an-epoch).

!!! warning "Two deletions end the guest at once"

    The guest then loses what it has not written to its volumes.

    - **The Machine is deleted while it migrates live**, until the migration ended or was rolled
      back. The hosts decide between them where the guest runs, and a power off from outside would
      have to wait for that. Wait for the end of the migration, or cancel it (remove its annotations)
      and wait for `Migration=False/RolledBack`, and delete the Machine then.
    - **Its MachineInstance is deleted:** by hand, with the namespace, or by a deletion of the Machine
      with `--cascade=foreground`, for which the garbage collector deletes the instance first. Delete
      the Machines without that option, and wait until they are gone before you delete a namespace.

If a deleted Machine was on its way to another cell, `Recovery` can say that it waits for the cell "to
which it was to move". That ends once the host there lets go or is cut off. If that host is lost and does
not come back, [order the recovery](#order-the-recovery-of-an-epoch), as the message says.

## A Machine that is Paused

**You see** the state `Paused`, and `Ready=False/Paused` on its instance with the runtime's message.

**It means** that a live migration failed and left the guest standing still on its host. The usual cause
is storage that does not answer: the runtime cannot finish the guest's outstanding writes, fails the
migration, and cannot let the guest go on. The Machine keeps its host, its volumes and its memory.

**It ends by itself once the storage answers:** the host then gets the guest to run again. Nothing else
happens by itself: no recovery, no fencing, and no new migration, also not for a drain, whose Machine
shows `Migration=False/Blocked` meanwhile.

1. Look at the storage first, and bring it back.
2. The Machine is well again when its state is `Running`.
3. If you cannot wait, set `spec.power: "Off"` (`ectoctl stop`), or move the Machine offline
    (`ectoctl move <machine> --to <its cell>`):

    ```sh
    epoch=$(kubectl -n <namespace> get machine <machine> -o jsonpath='{.status.epoch}')
    kubectl -n <namespace> annotate machine <machine> --overwrite \
      compute.ectobase.dev/migrate-mode=Offline compute.ectobase.dev/migrate=$epoch
    ```

    Both power the guest off, and **lose what is only in its memory**.
