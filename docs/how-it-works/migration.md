---
title: "Moving a Machine"
description: "Offline and live moves, inside a cell and between cells"
---

# Moving a Machine

A Machine moves when its host is drained, when its cell has no place for it, or when you ask for a new place. It
keeps its name, its UID, its volumes and its addresses. This page explains how a move works, offline and live, and
what happens if something fails on the way. How to order one is in
[A planned move](../operate/machines.md#a-planned-move), and how to turn on live moves in
[Live migration](../operate/live-migration.md).

## Offline or live

| | Offline | Live |
|---|---|---|
| The guest | is stopped, and boots at the new place | runs on, with its memory |
| How long it is down | as long as it takes to stop and boot | 1.4 seconds within a cell, 1.7 and 2.8 seconds between cells, in tests with real VMs |
| Works with | everything | a volume on Ceph, an evpn network, and hosts of one migration group |
| A disk on the host (`local-ephemeral`) | begins empty at the new place | cannot move live |
| State | the default | **experimental and off**. An operator turns it on in Cloud Hypervisor and in Ceph |

Who asks for a move can name a mode:

- `Offline`: it moves offline.
- `Live`: it moves live, or not at all. If it cannot, the move is `Blocked`, and the VM runs on.
- `Auto`: live if that is possible, otherwise offline if the class allows that.

A drain goes by the rules of `Auto`. After two transfers that failed, or if no host can receive the guest, the VM
moves offline if its class allows that.

**A VM can move live if**

- its class, its volumes and the class of its networks allow it
- the machine runtime of its host has the
  [capabilities for it](../operate/live-migration.md#live-migration-capabilities), and another host of the same
  migration group has room
- it is running, and has every volume plugged in
- it has no more volumes than the operator [lets move live](../operate/live-migration.md#limit-the-volumes)
- it has no `evictionStrategy: External`

A live move to another cell also waits until the Machine's own cell is `Connected` and `Trusted`.
[Live migration](../operate/live-migration.md) names who checks each of these, and what you see if one fails.

## What every move has in common

1. **The place comes first.** A new instance reserves room on another host. If there is none, nothing happens to the
   VM. It runs on, says why, and the search goes on.
2. **Then the old host lets go**, of the whole VM or of the guest that it sent.
3. **Then the new run begins**, at a later epoch. The old one is refused everywhere from then on.

A source is cut off by a Fence only if its host is lost, is not sure of its last writes or does not let go in time, or
if an operator orders it.

## Offline moves

The VM gets the order to stop once its new place is certain. A guest may take the time that it needs, up to a
limit of 10 minutes (`--release-timeout`). After that the VM is cut off, and its last writes may be missing. Until the
guest has stopped you can take the move back, and the VM is powered on again. Then the epoch is released, and there is
no way back: the host lets go of the disks and interfaces, and the VM starts at the place that was held for it.

If the host of the new place is lost before that, the place is given up and another one is looked for.

## Live moves within a cell

```mermaid
sequenceDiagram
  participant C as Cell
  participant S as Old host
  participant T as New host
  C->>T: Place, then grants that cannot write
  T->>T: Prepare to receive
  C->>S: Send the guest
  S->>T: Memory, while the guest runs
  S->>S: Pause the guest and send the rest
  S-->>C: The guest has left
  C->>C: The new epoch is the current one
  S->>S: Let go of disks and interfaces
  C->>T: The grants may write now
  T->>T: Resume the guest
```

The memory goes from host to host, never through an API server. The cell decides by **the word of the old host**:

| The old host says | Then |
|---|---|
| the guest has left | the new epoch counts, in one write of the cell's record. Only after that may the new host write |
| the guest stayed | the move is given up, and the VM runs on where it is. The new epoch stays used |
| nothing, and it is lost | its epoch is cut off as in any loss, and the VM starts anew from its volumes |
| that the VM ended there and it does not know whether the guest had left, for example after a restart | the same, but the host lets go by itself. It asks for the recovery with the reason `Terminated` |

What a host says after that changes nothing, and the new host never resumes a guest whose epoch was cut off. The cell's
record of the move is in `status.execution.migration` of the assignment.

While a guest is being sent, its new place and its old one both take room.

## Moves to another cell

Central begins these, if [the cell has no place](cell.md#what-the-drain-of-a-host-does) for a VM that has to leave its
host, or if you ask for it. An instance with the role `Reservation` holds the place in the other cell, while the VM
runs on. It never runs itself.

**Offline**, the VM stops. Its cell and the backends let go of everything, and the Machine gets its next range of
epochs in the other cell. The first run there takes over the room that was held. If central goes away after the VM was
told to stop, the VM stays off until central is back.

### How a guest changes its cell

Live, central prepares the move and the two cells carry it out, so it ends also if central goes away in between.

1. **Central prepares the next range** for the other cell at every backend, beside the one that is valid. Then it tells
   the old cell where the guest goes.
2. **The old cell gives the Machine up** on its own record (`status.execution.handover`), before its host sends the
   guest. It takes it back only if the host says that the guest stayed.
3. **The guest is sent**, and the old host lets go of its disks. The first volume of the VM, from which it boots, is
   let go last.
4. **The other cell takes over.** The backend of that first volume makes the new range the valid one, in one write,
   when the new host asks to write. It does so only once the old host let go or was cut off. This moment decides: from
   then on the Machine is the other cell's.

The new host waits for the old one's word about the disks. If 5 seconds pass in which the old
host lets go of no disk, the old cell cuts the old run off, as the guest stands still meanwhile.

**If the two cells cannot settle it, central does.** That is the case if a cell or a host is lost after the guest was
sent, or if the other cell says that it has no guest. For a lost cell an operator first has to confirm that nothing of
it runs any more, and the Machine's `Migration` condition says so. Central then sends a Fence to the backend of the first
volume alone. There are two outcomes:

- The backend ends both ranges. The VM starts anew from its volumes, at an epoch above them.
- The other cell was first. The backend refuses the Fence, and the Machine is that cell's.

While a VM is being sent, its old cell cannot recover it by itself.

### Who has the Machine right now

`status.responsible` on the Machine and on the assignment says it: `central` or the name of a cell. While the Machine
changes hands, `name` is empty and `movingTo` is the cell it goes to. It is there for people. Nothing is decided by it,
and a cell that is cut off shows what it knew last.

## How many move at once

A cell moves one VM at a time off its drained hosts (`--drain-concurrency` of `ectobase-cell-controller-manager`), and
central moves one at a time between cells (`--drain-concurrency` of `ectobase-controller-manager`). The two count apart.
Raise them if your storage and network can take it.

## What you see on the Machine

Moves that central leads show in `status.migration`, with one of these phases. A move inside a cell shows on the
assignment.

| Phase | What happens | If it fails now |
|---|---|---|
| `Preparing` | the place is looked for, and for a live move the grants there are made ready | the VM runs on |
| `Stopping` | offline: the guest is stopped, then everything is let go | the VM is powered on again, as long as its epoch is not released. After that it starts at a new place |
| `Migrating` | live: the guest is sent | the VM runs on, if its host says that it stayed |
| `SwitchingOver` | live: the guest has arrived, and the other side takes over | it goes on at the new place, or the VM starts anew from its volumes |
| `RollingBack` | the attempt is given up, and what it reserved is let go | |

A live move that ends without the guest's memory starts the VM from its volumes, as after a power cut
(`LocalRecovery=True/MemoryDropped` on the assignment). A guest that stands still after a failed move is
[`Paused`](../operate/machines.md#a-machine-that-is-paused).
