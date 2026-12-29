---
title: "Failure, fencing and recovery"
description: "What happens when a host, a cell or central is lost, and what keeps a disk from two writers"
---

# Failure, fencing and recovery

When a host goes silent, nobody can tell whether it is dead or only cut off. If its VMs start elsewhere too
early, two hosts write to one disk. This page says how ectobase rules that out, what goes on during each kind of
failure, and when it needs you. What to do in a failure is in
[Remove or lose a host](../operate/remove-host.md), [Recovery and fences](../operate/fences.md) and
[A lost cell](../operate/lost-cell.md).

## The rules

- No VM stops because it cannot reach a control plane.
- A VM starts elsewhere only once its old host let go of it, or was cut off from its disks and its network.
- Silence proves nothing. It starts a recovery, but never frees a disk, an address or room on a host.
- If it cannot be proved that the old run is cut off, the VM waits, and says for what.
- A call with an unknown outcome is not made a second time under another name. It is settled first.
- An answer from a cache, or none, is no order to delete.

## What still works when something is out

| What is out | VMs | What waits |
|---|---|---|
| central's API, or the Kubernetes under it | run on. The cells start, move and recover them | new Machines, moves to other cells, every change that you make in central |
| the connection between central and one cell | run on. That cell works alone | the same, for that cell. After 5 minutes (`--cell-grace`) central declares it lost |
| the etcd or API server of a cell | run on | everything in that cell: starts, moves and recoveries |
| a computelet, for less than the Lease and the grace period | run on | changes to the VMs of this host |
| a host | those on it end, or are cut off | their recovery, until the host counts as lost |
| a provider's controller, or its backend | those that have their disk or interface run on, if the backend itself does | what needs a new disk, interface or cut |
| the storage or the network itself | may stand still or be unreachable | that is up to the storage and the network |

A recovery without central still needs the cell, the provider, its backend, and whatever the provider keeps its
state in. For evpn this is by default the Kubernetes under central, so a cell cannot recover a VM with an evpn
interface while that is out
([how to change it](../operate/providers.md#a-provider-that-serves-cells-directly)).

## How an old run is shut out

Each run of a VM has a number, its **epoch**, and epochs only go up. Providers keep on record which epoch may use a
volume or an interface, and refuse every call of one that has ended.

- **Central lends ranges.** With the assignment at epoch N it gives the cell the 1000 epochs after N. Each run in the
  cell takes the next one, on the same host or on another. The next assignment, to whatever cell, begins above the
  whole range. So any two epochs of a Machine can be compared, whoever counted them.
- **Providers know the range.** `Delegate` records which cell has a volume or interface, for which assignment and
  epochs. A provider makes a cell's calls under that record, and its backend refuses the calls of any other cell. The
  record ends when the assignment's grant is released or its range is cut off, and never comes back.
- **A Volume counts for itself.** It has epochs of its own, as it can outlive its Machine.
- **An interface that is added later does too.** It gets the 1000 epochs above everything that the Machine used so
  far. So it can come back after it was removed, although its provider ended the range before for good. The next
  assignment begins above that range, and there the interface counts as the Machine does again.

A number alone stops nobody: a host that is cut off from the cell reads no database. So the old run also has to be
**fenced**, which means that the backend itself keeps it from writing. The order is an object, a `Fence`. It names
each provider that has to cut something off, and the next epoch begins only once all of them have.

| Provider | How it cuts off a run |
|---|---|
| Ceph | Each volume of each run has a Ceph user and a client address of its own. A Fence blocks exactly that address, so other VMs of the host keep their disks ([the provider](https://ceph.ectobase.dev/how-it-works/fencing/)) |
| evpn | It withdraws the routes of the interface. Every host that follows the fabric then drops the frames of the old one. A host that is itself cut off from the route reflectors keeps what it had until it is back ([its known gaps](https://evpn.ectobase.dev/how-it-works/limits/#known-gaps)) |
| a disk on the host | It is lost with its host, and the next run begins with an empty one |
| another storage, if it can only cut off whole hosts | It does so by [the host's addresses](state.md#which-addresses-belong-to-a-lost-host). If it cannot be sure, the VM waits until an operator confirms that the host is off |

!!! note

    The old VM may go on running on its lost host. Its writes are refused and its traffic goes nowhere, and the host
    ends it once it is back.

## What happens when a host is lost

```mermaid
flowchart TB
  l["the host's Lease is not renewed"]:::warn
  g["the grace period is over:<br/>the host is Lost"]:::warn
  b{"are most hosts<br/>of the cell lost?"}:::neutral
  w["wait: more likely the network<br/>or the cell is at fault"]:::danger
  f["Fence: each provider<br/>cuts the old run off"]:::cell
  q{"did all of them?"}:::neutral
  o["wait, and say for whom"]:::danger
  n["next epoch:<br/>new host, same disks and addresses"]:::host
  l --> g
  g --> b
  b -->|"yes"| w
  b -->|"no"| f
  f --> q
  q -->|"no"| o
  q -->|"yes"| n
  classDef cell fill:#CFF1EC,stroke:#0D8A88,color:#042D31
  classDef host fill:#DCE9F5,stroke:#3F6E9A,color:#042D31
  classDef warn fill:#FFF2C9,stroke:#A77A06,color:#042D31
  classDef neutral fill:#EEF3F3,stroke:#647F84,color:#042D31
  classDef danger fill:#FBDCDC,stroke:#C0373A,color:#042D31
```

1. **The Lease runs out.** A computelet renews it every 10 seconds, for 40 seconds. It stops if the machine runtime
   does not answer.
2. **The grace period passes.** It is `hostGracePeriod` in the cell's `CellConfiguration`. It has no default, and
   the [installation guide](../operate/cell.md#installing-a-cell) uses 2 minutes. The cell counts by its own clock. Then
   the host is `Lost`.
3. **The cell checks how many are lost.** If it is more than one host and more than half of all, no recovery starts
   (`HostsLost`). [What you can do then](../operate/remove-host.md#many-hosts-lost-at-once).
4. **The cell makes a Fence** for each VM of the host, and the providers cut the old runs off.
5. **The VM starts elsewhere**, from its volumes. What it had only in memory is gone, as after a power cut. It keeps
   its addresses.
6. **If no healthy host has room**, the cell [gives the Machine back](cell.md#what-a-cell-without-room-does) to
   central, which looks for another cell.

**When the host comes back** it is put into service by itself. It keeps the VMs that were not recovered. Those that
were it ends, and lets go of their disks and interfaces, before it takes anything new. The Fences then go away
([when one stays](../operate/fences.md#a-fence-that-stays)).

**If a VM ends but its host lives**, no Fence is needed: the host lets go, and the cell starts the VM again. If the
host does not let go, or does not know whether every write arrived, the cell cuts that one VM off
([all cases](cell.md#how-one-run-ends-and-the-next-begins)).

## What happens when a cell is lost

Central declares a cell lost when its agent has not renewed the heartbeat for 40 seconds and then 5 minutes. Its VMs
may well run on, and the cell may recover them itself. So central starts none of them elsewhere on its own.

1. An operator finds out what happened to the cell.
2. If it is healthy, the operator readmits it. Nothing has changed for its VMs.
3. If it failed, the operator confirms that nothing of it runs or writes any more. Then central ends the ranges of its
   Machines with Fences at the storage, and gives the Machines to other cells.

!!! danger "The confirmation is believed"

    Nothing checks the operator's word that a cell is out. If the cell still runs, and its storage cannot cut it off,
    two VMs can write to one disk. Follow
    [A Lost cell](../operate/lost-cell.md#a-lost-cell-confirming-exclusion-and-readmitting) step by step.

Central does not need to know how far the cell got. Suppose that the cell moved a VM from epoch 18 to 19 while central
still sees 18. Central's Fence ends the whole range, so 19 is refused as well.

## Who recovers what

| What is to be done | Who does it | Needs central |
|---|---|---|
| start a VM again that ended by itself | the cell | no |
| recover a VM from a lost host | the cell | no |
| move a VM within the cell, empty a host | the cell | no |
| find a place in another cell, for a VM that has none in its own | central | yes |
| move a VM to another cell | central begins it. A live move then ends [without central](migration.md#how-a-guest-changes-its-cell) | yes, to begin |
| recover VMs of a lost cell | central, after an operator's word | yes |
| create or delete a VM, switch it on or off | you, in central | yes |

Only one side looks for a place at any time. As long as the cell has the Machine, central does not. Once the cell gave
it back, the cell never starts it again.

A cell can only use what it was given. It cannot make a network or a volume, take one of another cell, or use one
outside of its range of epochs.

## After a restore from a backup

A restored database is older than what runs. It may not know a VM that is running, or have an old epoch for it. The
providers' records were not restored with it, and still refuse what has ended. But the restored side has to learn what
really runs before it starts anything.
[Restore a database](../operate/restore.md) has the steps for a cell and for central, and they are not optional.
