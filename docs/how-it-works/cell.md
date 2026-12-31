---
title: "A cell and its processes"
description: "The cell agent, the scheduler and the controller manager of a cell, and what they decide on their own"
---

# A cell and its processes

A cell starts, moves and recovers its VMs by itself, also while central is away. This page says which
processes do that, how the cell ends one run of a VM and begins the next, and what a waiting Machine
tells you. The last sections are for whoever operates a cell: flags, elections and the conditions
that a cell reports of itself.

An **epoch** is the number of one run of a VM. An **assignment** is the object with which central
gives a Machine to the cell, and an **execution** is the object of one run
([the overview](index.md#the-course-of-one-vm) has both in context).

## Which processes there are

A cell runs three controller processes beside its API server and etcd. Each is a Deployment with a
certificate of its own. They reach the cell-apiserver through the ConfigMap `<release>-cell-kubeconfig`,
with their own Secret mounted at `/etc/ectobase/cell`. Only the cell agent also reaches central.

| Process | Deployment | Identity | What it does |
|---|---|---|---|
| cell agent | `<release>-cell-agent` | `ectobase:cell-agent` | registers the cell, keeps its heartbeat, fetches assignments, and reports state, room and health to central |
| cell scheduler | `<release>-cell-scheduler` | `ectobase:cell-scheduler` | picks a host for each execution, reserves the room and binds the execution to the host |
| cell controller manager | `<release>-cell-controller-manager` | `ectobase:cell-controller-manager` | declares hosts lost, drains hosts, makes and ends executions, their grants and the cell's Fences, and marks grants that no provider serves |

The cell-apiserver lets each write only what is its own:

- **The cell agent** delivers the copy of an assignment and of its grants, never bound to a host, and writes
  `status.delegation.phase`. It sets `Active` only on the copy whose grants it checks.
  If that copy is replaced or its spec changes, the agent checks the grants again.
  An extra disk or interface left by another writer keeps the copy pending. Central reports
  `Delivered=False/WaitingForGrants` until the lists agree.
- **The cell scheduler** alone binds: `spec.hostRef`, the host label and `HostScheduled`. It places
  executions, never an assignment. With the binding it puts the computelet's finalizer on the
  execution, and with the host label on a volume's grant. From then on the object goes only once that
  host let go of it, also if the host never took it.
- **The cell controller manager** alone makes and deletes executions, their grants and the cell's
  Fences, and keeps the record of the runs in `status.execution` of the assignment's copy. It alone
  declares a host Lost, asks for a recovery with the reason `HostLost` or a move with the reason
  `Drain`, and releases what a deleted Host held. The grant of an interface is the exception: it stays
  held until the host is cut off
  ([a deleted host that never let go of an interface](../operate/fences.md#a-deleted-host-that-never-let-go-of-an-interface)).
- **A provider** answers for the grants and the Fence entries of its own pool or plugin.

The order of these steps is checked for everybody, an administrator of the cell included: an epoch
begins only once the one before was released and nothing of it is left, or once its Fence is `Complete`.

## How one run ends and the next begins

An assignment comes with 1000 epochs. How the cell ends one depends on the host:

| The host | How the epoch ends |
|---|---|
| **is alive**, and the VM ended for good, a backend answered with another binding or a later epoch, or the host is drained | The cell **releases** the epoch: it deletes the execution and its grants. The next one starts once the host let go of all of it. This is final from the moment `status.execution.release` is set |
| **is alive, but does not stop the VM or let go** within `--release-timeout`, 10 minutes by default | The cell **cuts the epoch off** with a Fence of the reason `ReleaseUnsure`. The next one starts once that is `Complete` |
| **is alive, and let go of a volume without knowing whether every write arrived** | the same, at once. The VM starts from its volumes, and its last writes may be missing |
| **is alive, the guest left it in a live move, and it says nothing of a volume** | It is cut off 5 seconds later, as the guest stands still meanwhile. Inside a cell the provider does that when the target asks, without a Fence. If the guest went to another cell, the source's cell makes a Fence (`ReleaseUnsure`). For an interface the host has `--release-timeout` |
| **is Lost**, also while it still had to let go | The storage and the network cut the epoch off, by a Fence with the reason `HostLost`. The next one starts then |

Good to know about `--release-timeout`:

- The time to stop the VM counts from the order to stop. Once the VM is off, the host has the same time
  to let go of the rest, from when it was told to let go of the last thing. Both count anew when the
  cell controller manager starts.
- A VM that its user only powered off is not cut off. Its assignment says `StopOverdue=True`.
- A storage that can only cut off whole hosts, by their addresses, cannot tell whether this one still
  writes. The Machine then waits until the host lets go after all, or an operator confirms that it is
  off.

The cell-apiserver accepts a Fence with the reason `ReleaseUnsure` only if one of these holds:

- the storage provider recorded the host's word on a grant of exactly that epoch
- the guest of that epoch left for another cell
- the host was told to let go: the execution is being deleted, or it is gone and every volume of the
  epoch that is left is being deleted

!!! note "What this guarantees"

    Only one run can write the volumes and has the network. It does not mean that only one VM runs: on a
    lost host the old one may go on, cut off, until somebody reaches the host.

**When the epochs run out.** From 900 used epochs on, the assignment says `LocalEpochsLow`. At the last
one the cell does not move the Machine any more. A move by central gives it a new range.

## What a waiting Machine says

While a Machine waits in its cell, the assignment says why in `LocalRecovery=False`, in the cell and in
central. While it is `WaitingForFence`, the Machine shows `Recovery=False/Fencing`, whatever ended the
old epoch, and `Recovery=True/Recovered` once it runs again.

| Reason | What it waits for |
|---|---|
| `HostsLost` | more than one host, and more than half of the cell's, are lost or do not renew their Leases. It goes on when hosts come back, or on [an operator's word](../operate/remove-host.md#many-hosts-lost-at-once). Central holds back what it recovers itself for the same reason |
| `AwaitingOperator` | the Machine is to leave a drained host but its guest is paused. An operator decides how to recover it |
| `CentralUnavailable` | the Machine does not run, no healthy host of the cell has room, and the cell cannot reach central. The cell starts it as soon as a host has room, or gives it back once central is reached. The message has the scheduler's reasons |
| `WaitingForOfflineMove` | the cell looks for a place for an offline move. The message says why, for example which migration group has no other host. A running VM stays on its host meanwhile |
| `NoPlaceInCell` | no other host of the cell takes the Machine, which is to leave a drained host. Its VM runs on, and the cell tries again. The message gives the scheduler's reasons or says that most of the cell's hosts are lost |
| `Stopping` | the guest has not stopped yet, on a drained host or of an assignment that ends. The message says when the cell cuts it off by itself |
| `Releasing` | the host has not let go yet of what the message names. The message says when the cell cuts it off by itself |
| `InUse` | a backend still has another holder of the volume or interface, which neither let go nor was cut off |
| `DelegationEnded` | an operator, who orders the Machine's recovery: a backend has ended the cell's right to a volume or interface, and central knows nothing of that |
| `WaitingForFence` | the enforcers in the message have not cut the old epoch off yet |
| `WaitingForGrants` | a volume or interface that the Machine had is not Ready in the cell |

What to do about `Stopping`, `Releasing`, `InUse` and `DelegationEnded` is in
[A delegated Machine that waits in its cell](../operate/machines.md#a-delegated-machine-that-waits-in-its-cell).

`LocalRecovery=True` waits for nothing. It says that the VM started again from its volumes and may miss
its last writes: `ReleaseUnsure` after an epoch whose host was not sure of them, `MemoryDropped` after a
live move that ended without the guest's memory. It stays until the next epoch. The Volumes say it
until [somebody acknowledges it](../operate/machines.md#a-host-that-is-not-sure-of-the-last-writes).

## What a cell without room does

**It gives the Machine back to central.** That is for a Machine that does not run: at its first start,
or once its lost host is cut off. A VM that runs is never given back.

1. The scheduler looks at every host of the cell once. A host's room for local disks shows only when it
   is asked for one, so if that host refuses, the cell tries the next.
2. If no healthy host takes the execution, the cell deletes it and writes the reason `NoRoom` to
   `status.execution.release`. From then on it never starts the Machine by itself, whatever becomes
   free. Only central looks for a place now, so the two cannot both start it.
3. Central ends the range, without a Fence as nothing runs, and places the Machine like a new one. If
   the last host that refused it is lost before the providers let go of its grants, the cell cuts that
   host off first, and central waits for this as well.
4. A cell that gave it back is chosen again only if no other one fits, and among those the first to have
   done so. If no cell has room, the Machine waits in central and starts as soon as one reports some.

**A host that is not healthy does not count**, whatever fails there and on however many hosts. That is
one that

- does not renew its Lease, is `Lost`, drained, not `Ready` or quarantined
- has no usable allocation record, or still lets go of something after a loss
- has a failing volume plugin, network plugin or provider that this Machine needs

So an outage of a plugin can send a VM that is about to start to another cell. It touches none that
runs. A plugin that only restarts does not count as failing: that takes
[three failed probes in a row](../operate/hosts.md#when-the-machine-runtime-counts-as-down). After a start of the cell scheduler, the cell gives nothing back until each host had the time of
one Lease to renew it. After a [restore of the cell's etcd](../operate/restore.md#restoring-a-cells-etcd)
it waits until that procedure is over, as it cannot know before that the Machine never ran there.

**While central cannot be reached, the cell keeps the Machine**, as nobody else could start it. It goes
on looking on its own hosts for as long as it takes (`LocalRecovery=False/CentralUnavailable`), and gives
the Machine back if there is still no room once central is reached. A Machine that was given back shortly
before central went away waits for central.

The cell agent knows whether central is reached: it asks central's API every 10 seconds, and after each
answer renews the Lease `ectobase-cell-agent-central` in `ectobase-election`, which lasts for 30 seconds. Only
a renewal that the cell controller manager saw itself counts. So after a power loss of the whole cell, and
while the cell agent is down, central counts as not reached.

**If all cells give it back**, central asks them all once more, and then backs off before each further
round: 10 seconds, doubled up to 5 minutes (`--advance-backoff`, `--max-advance-backoff` of
`ectobase-controller-manager`). The Machine says `Recovery=False/BackingOff`. This can happen because
central goes by what cells report as their room, their network plugins and their providers
(`status.servingProviders`), and cannot see all of it, for example not that a volume plugin fails. Room
that appears meanwhile is used when the wait ends, at most 5 minutes later.

## What the drain of a host does

With `spec.drain` on a Host, the cell moves its VMs to other hosts, one after the other:

1. **It holds a place first.** The next execution is made and only reserves room on another host. Without
   a place the VM runs on, the Machine says `NoPlaceInCell`, and the cell tries again after 30 seconds. If
   the host with the place is lost, the place is given up at once.
2. **It moves the VM**, live if everything allows that, otherwise offline.
   [Moving a Machine](migration.md) has the rules and the steps.
3. **It says when the host is empty**: `Drained=True`.

- `--drain-concurrency` of `ectobase-cell-controller-manager`, 1 by default, is how many Machines of the
  cell are on their way at once. Two drained hosts of a cell share it.
- If you end the drain while a guest is still being stopped, its VM is powered on again. Once its epoch is
  released, there is no way back.
- A Machine with `spec.evictionStrategy: External` stays. Its assignment and the Machine say
  `EvictionRequested=True/HostDrain`, and the message of `Drained` names it.
  [Its own controller replaces and deletes it](../operate/machines.md#machines-that-their-own-controller-replaces).
- **If the cell has no place**, the assignment also says `MigrationRequested=True/NoPlaceInCell`. Central
  then looks for a place in another cell and [moves the Machine there](migration.md#moves-to-another-cell).
  The cell goes on trying itself. If it finds a place before its epoch is released, it uses that, and
  central gives its attempt up. Without central no such move starts, and the VM runs on.

## What central sees of it

The assignment in central shows the current execution: its epoch and host, its state, and conditions such
as `LocalEpochsAvailable` and `LocalRecovery`. While a provider refuses the execution's host a volume, the
assignment and the Machine say `VolumesAuthorized=False` as well.
[The whole list](lifecycle.md#what-crosses-between-central-and-a-cell) is with the delivery. If the cell is
cut off, central shows what it knew last.

When a volume or an interface is taken from a Machine, or the Machine from the cell, the cell agent keeps the
copy of its grant until the assignment names it no more, the record of the runs has no entry of it and no
execution's grant refers to it. As long, the finalizer `runtime.ectobase.dev/cell-agent` holds the grant in
central, and with that the claim at the backend.

When a grant name is reused, the copy in the cell can be newer than the grant in the agent's cache.
If their central UIDs differ, the agent reads central directly. It keeps the copy while its original is
live or the read fails. Once central has deleted, replaced or started deleting the original, the same
checks in the cell still apply.

## The flags of the scheduler and the controller manager

Set them in `cellScheduler.flags` and `cellControllerManager.flags`. The chart sets `--cell-kubeconfig`.

| Flag | Default | Meaning |
|---|---|---|
| `--cell-kubeconfig` | `/etc/ectobase/cell-kubeconfig/kubeconfig` | the cell-apiserver, with the certificate of the process |
| `--lease-namespace` | `ectobase-system` | the namespace of the hosts' Leases |
| `--leader-elect` | `true` | must stay `true`: two replicas without an election would both bind |
| `--leader-election-namespace` | `ectobase-election` | must stay `ectobase-election` |
| `--progress-stall-bound` | `2m` | how long one step may run before the process counts as stalled |
| `--drain-concurrency` | `1` | controller manager only: how many Machines of the cell leave drained hosts at once |
| `--live-migration-max-volumes` | `8` | controller manager only: [how many volumes a VM may have that moves live](../operate/live-migration.md#limit-the-volumes). `0`: no limit |
| `--release-timeout` | `10m` | controller manager only: how long a live host may take to stop a VM, and then to let go of it. After that the cell cuts it off, and its last writes may be missing. `0`: no limit |
| `--cell-api-qps`, `--cell-api-burst` | scheduler `100`, `200`; controller manager `50`, `100` | the rate limit of the process for the cell-apiserver. One placement costs the scheduler about 8 requests |
| `--metrics-bind-address`, `--health-probe-bind-address` | `:8080`, `:8081` | |

!!! warning "Choosing `--release-timeout`"

    Set it well above the grace period of the machine runtime, after which that ends a guest by force
    (Cloud Hypervisor: `--graceful-stop-timeout`, 60 seconds). An outage of the storage counts too, so
    set it to more than the outages that you expect.

## How a second replica takes over

`cellScheduler.replicas` and `cellControllerManager.replicas` are 1 by default. More of them are standbys,
which are Ready. The chart makes no PodDisruptionBudget: with one replica, `minAvailable: 1` would block
every drain of a node. The pods stop within 30 seconds (`terminationGracePeriodSeconds`): the processes
shut down within 15 seconds and hand their lead back.

**Elections.** The election Leases are in `ectobase-election`, the only namespace in which the cell takes
them:

| Process | Lease |
|---|---|
| cell agent | `ectobase-cell-agent.ectobase.dev` |
| cell scheduler | `ectobase-cell-scheduler.ectobase.dev` |
| cell controller manager | `ectobase-cell-controller-manager.ectobase.dev` |

**A stalled leader steps down.** The leading scheduler and controller manager each renew a second Lease,
`ectobase-cell-scheduler-progress` and `ectobase-cell-controller-manager-progress`, every 5 seconds for 20
seconds. They do so only while their caches are synced and no step has run longer than
`--progress-stall-bound`. To have nothing to do is progress. A leader that stalls for that bound plus the
20 seconds exits, and a standby takes over. The readiness check `progress` fails while the leader has not
renewed in time. A fresh progress Lease shows that the process gets on, not that what it does is right.

**A leader that was replaced writes nothing more.** The scheduler and the controller manager send, with
each write but those to Leases, the header `Ectobase-Fencing-Token`. It names their tenure: the election
Lease's UID, its holder and its `leaseTransitions`. The cell-apiserver admits the write only if the Lease
still says the same, and if it saw the Lease renewed in time by its own clock.

| The tenure in the header | Answer |
|---|---|
| is not the Lease's, or missing or malformed | 403, with the reason (`missing fencing token`, `malformed fencing token`, `stale fencing token: …`) |
| was not seen renewed in time | 429, and the process tries again. A cell-apiserver that just started waits for the next renewal, at most 2 seconds |

- No clock but the cell-apiserver's own counts. The holder's `renewTime` is only compared for change.
- The token is checked when a write is admitted, not when it is stored. The room on a host does not depend
  on it: that is protected by the version of the `HostAllocation`.
- A process exits as soon as its Lease shows another tenure, and its pod starts again as a standby. If you
  delete an election Lease by hand, the holder exits and a new election follows.
- An administrator's writes need no token, and the header is ignored on them.

## What a cell reports about its processes

The cell agent writes two conditions to the cell's `ComputeCell` in central:

| Condition | True when | Otherwise |
|---|---|---|
| `SchedulingReady` | the scheduler's election and progress Leases are fresh, and at least one host can take a VM: it is `Ready`, its Lease is live, it is neither Lost nor draining, and its allocation record is not quarantined | `SchedulerUnavailable`, `SchedulerStalled`, `CellConfigurationMissing` or `NoEligibleHosts` |
| `RecoveryControllerReady` | the same two Leases of the controller manager are fresh | `ControllerManagerUnavailable` or `ControllerManagerStalled` |

"Fresh" means that the cell agent saw it renewed, a progress Lease by the holder of the election. A Lease that
it only found at its start, or that was handed back without a holder, is not.

Central places nothing in a cell while `SchedulingReady` is not True. `RecoveryControllerReady` is for you,
and holds back no placement. The VMs run on while either process is down.
