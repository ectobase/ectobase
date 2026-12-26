# Operating a cell

This page covers what a cell admin does when a cell's allocation records
and its bindings disagree (the design is `cell allocation and fencing
design` §4.11 and §4.17), and what an operator does when central declared
a cell lost.

## Allocation records and the sweep

Every Host incarnation has a `HostAllocation` record, named after the
Host. A record holds an entry for each instance copy bound to the Host,
and for each reservation not bound yet. The cell refuses a bind without a
Reserved entry, and it refuses to label a network grant copy for a host
until the owner's entry holds the interface's NIC slot.

The cell scheduler's allocation sweep checks this at the start of every
tenure and then every `--allocation-sweep-period` (10 minutes by default).
It lists the instance copies, the records, the Hosts and the network grant
copies at one etcd revision, classifies every host, and confirms each
inconsistency with uncached reads before it quarantines the record. The
scheduler places nothing in a tenure until its first sweep has completed.

| Class | Meaning | What happens |
|---|---|---|
| Consistent | the record explains every binding to the current incarnation | nothing |
| `MissingRecord` | no record, and instances are bound to the incarnation | the scheduler creates the record quarantined `MissingRecord` |
| `MissingReservation` | an instance is bound to the incarnation without an entry | the sweep quarantines the record |
| `EntryMismatch` | an entry's resources, Machine or a labelled interface's plugin differs from its bound instance's | the sweep quarantines the record |
| Retired | the record is of an earlier incarnation | the scheduler releases its entries and deletes it once none is left |

An instance bound to an earlier incarnation of the name is a lost
incarnation, not an inconsistency: the host watch asks for its recovery.

A quarantined record takes no reservation, no NIC grow and no bind, and
the broker reports nothing allocatable on its host. Running VMs keep
running, and releases go on.

Metrics:

- `ectobase_cell_snapshot_retries_total`: snapshots discarded and taken
  again (a LIST answered at another revision, a compacted revision, or a
  failed LIST). A rising count with no completed sweep means the sweep's
  snapshot cannot be taken.
- `ectobase_cell_unallocated_bindings`: bindings to a current incarnation
  without an entry, at the last complete sweep. Anything above 0 needs the
  repair below.

## Repairing an inconsistent host

Only a cell admin repairs a record. Nothing adopts a binding
automatically: an unexplained binding means a bug, an etcd restore or a
direct etcd write, and adopting it silently would hide that.

1. Inspect the record and the instances bound to the host:

   ```sh
   kubectl get hostallocation H -o yaml
   kubectl get machineinstances -A -l runtime.ectobase.dev/host=H
   ```

   `spec.quarantine.reason` and `spec.quarantine.message` name the
   inconsistency and the instances.

2. For each unexplained binding, decide:
   - **Keep it: adopt.** Add a `Bound` entry with `adopted: true` and the
     instance's demand (its UID, epoch, namespace and name, Machine UID,
     resources, and each interface on its grant copy's plugin). Capacity is
     not checked; the record may become `Overcommitted`.
   - **Remove it.** Stop the guest, then unbind or delete the copy through
     the ordinary paths.

3. For a mismatched entry, remove the entry (the cell admits the removal
   once the removal rules allow it), then adopt the instance as in step 2.

4. Clear the quarantine: remove `spec.quarantine`. The cell checks the
   whole host again and refuses while anything is still unexplained. The
   clear also needs the host's inventory to echo the quarantine's nonce, of
   the current session, and a renewal of the host's Lease after the record
   was last written. Wait for the computelet's next inventory report if the
   cell says so.

5. For `MissingRecord`, do steps 2 to 4 on the quarantined, empty record
   the scheduler created. Alternatively, create the record yourself with
   adopted entries.

The scheduler clears an allocation quarantine on its own when the
inconsistency went away without a repair (for example, the unexplained
instance was deleted), under the same checks. It never adopts, and it
never clears the quarantine of a `restorePending` record (see
[Restoring a cell's etcd](#restoring-a-cells-etcd)).

## A Lost cell: confirming exclusion and readmitting

Central declares a cell lost when its heartbeat stayed expired for
`--cell-grace` ([A cell's
loss](deployment.md#a-cells-loss)). Nothing
recovers on its own across a cell's loss: an operator decides, for that
loss, with two annotations on the `ComputeCell`. Both name the **loss
ID**, a UUID; an annotation naming an earlier loss does nothing.

Keep the duration of the Lease and its grace period together above 60 seconds, for a cell
(`--heartbeat-duration` and `--cell-grace`) as for a host (`--lease-duration` and
`hostGracePeriod`). If a connection goes silent without being closed, because the machine
behind it died for example, a healthy cell or host renews nothing until its client gives the
connection up, which takes up to 55 seconds. With a shorter time it would be declared lost.
A cell has 40 s and 5 min by default, a host 40 s; its grace period has no default, and the
guide uses 2 min.

What you see:

- the `ComputeCell` is `Lost=True/HeartbeatLost`, its message starting
  `loss <ID>:`;
- each Machine placed on it reports `Recovery=False/AwaitingExclusion`.

The cell itself notices nothing: it goes on running, starting and recovering
its Machines.

Read the loss ID from the condition or from the Lease that decides it:

```sh
kubectl get computecell C -o jsonpath='{.status.conditions[?(@.type=="Lost")].message}'
kubectl -n ectobase-cells get lease cell-C -o jsonpath='{.metadata.annotations.compute\.ectobase\.dev/lost}'
```

Never remove the Lease's `compute.ectobase.dev/lost` marker by hand, and do not delete
a Lease that has it: both take the loss back without a readmission. The readmission
below removes the marker, after its checks.

### The cell is healthy again: readmit it

A partition healed, and the cell's Machines kept running there. Readmit
it without recovering anything:

1. Check that the cell is `Connected=True` again and that you did not
   confirm its exclusion for this loss (no Machine of it was recovered
   elsewhere).
2. Readmit it:

   ```sh
   kubectl annotate computecell C compute.ectobase.dev/readmit=<ID>
   ```

3. `Lost` clears, and central places Machines on the cell again.

The readmission waits, and `Lost`'s message says why, while a Machine
whose current epoch is on the cell has a Fence in progress: its recovery
from this loss is not over.

### The cell failed: confirm its exclusion, recover, then readmit

1. Make sure nothing of the cell executes any more: power its hosts off,
   or cut them off from storage and the network. The confirmation is your
   claim; nothing checks it.
2. Confirm the exclusion of this loss:

   ```sh
   kubectl annotate computecell C compute.ectobase.dev/exclusion-confirmed=<ID>
   ```

3. Central fences each Machine placed on the cell (`CellLost`), and starts it in another
   cell that takes it. Nobody in the lost cell is asked. Each storage and network provider
   cuts off the old runs of these Machines. The Fence also names storage addresses, for a
   storage that cuts off whole hosts: those of the Machine's host, and for a delegated
   Machine those of all the cell's hosts, as it may run on any of them. A Machine that no
   other cell takes starts in this one again after the readmission.

   One Fence names at most 16384 addresses, enough for 1000 hosts with 16 each. If the
   cell states more, there is no Fence, and the `Recovery` condition of its delegated
   Machines is `AwaitingOperator` and says how many there are. If only an earlier epoch
   of a Machine is still there, as after a live move, an event on the Machine says so.
   Only a cell with more than 1000 hosts of 16 addresses each states so many honestly.
   Otherwise
   [shut the cell out](#shutting-out-a-cell-that-somebody-has-taken-over) if you have not,
   so that it cannot write them again. Then remove from central the addresses that no host
   of the cell has. If you do not know which these are, remove all of them: central then
   relies on your word alone that its hosts are off.

   ```sh
   kubectl patch computecell C --subresource=status --type=merge -p '{"status":{"hosts":null}}'
   kubectl get machineinstances -A -l runtime.ectobase.dev/cell=C --no-headers \
     -o custom-columns=NS:.metadata.namespace,NAME:.metadata.name |
   while read -r ns name; do
     kubectl -n "$ns" patch machineinstance "$name" --subresource=status --type=merge \
       -p '{"status":{"hostAddresses":null}}' </dev/null
   done
   ```

   Central tries again within 30 seconds.
4. When the cell comes back, its broker reconnects and deletes the copies
   central retired, and the cell stops what still runs of them. Until then it
   runs without its disks and its network. Check in the cell that none of the
   recovered epochs remains:

   ```sh
   kubectl get machineinstances -A
   ```

5. Readmit it (`compute.ectobase.dev/readmit=<ID>`, as above). It waits
   for the Machines whose current epoch is still on the cell with a Fence
   in progress: recover or delete them first. Readmission never brings an
   obsolete copy back: its epochs stay fenced at the providers.
6. With Ceph and evpn the hosts can take new work at once. What cut off the old runs stays
   on Ceph's blocklist for a while, and blocks no host and no new disk. The provider removes
   it by itself once no old client can write any more, after about 3 to 4 hours (from
   Ceph 20.2.4). If it cannot, `ectobase_ceph_fence_removal_held` is above 0, and the Ceph
   provider's operations guide says why, and how to end one by hand with
   `fence release`. Never edit the blocklist itself: the provider puts the entry back, opens
   an integrity incident and refuses new storage access.

### Shutting out a cell that somebody has taken over

Whoever controls a cell has its identity in central, and can keep its heartbeat going. So
the cell does not become Lost by itself, and without a loss nobody can confirm its
exclusion. Take its identity away first:

1. Close central to it, and stop placement there. `revoked` closes Ectobase's API and denies it
   every new certificate. The higher number takes the right to renew the heartbeat from the
   certificate that it has:

   ```sh
   kubectl get computecell C -o jsonpath='{.spec.credentialGeneration}'   # N; empty is 0
   kubectl patch computecell C --type=merge -p '{"spec":{"revoked":true,"credentialGeneration":N+1}}'
   ```

2. Check that the heartbeat has ended. This takes about
   a minute with the defaults, and up to two and a half with a longer
   `--heartbeat-duration`:

   ```sh
   kubectl wait computecell C --for=condition=Connected=False --timeout=3m
   ```

   If `Connected` does not turn `False`, look whether the RoleBinding
   `cell-C-heartbeat` in `ectobase-cells` has the new number: the controller manager writes it.
3. Wait for `Lost`. It comes `--cell-grace` after the last renewal ran out, so after about 7
   minutes at the latest with the defaults. Do not reset the cell's registration before
   that: a cell that is not registered does not become Lost.
4. Power its hosts off, or cut them off from storage and the network. Until central has
   fenced its Machines, the cell can go on running them, and it can start and recover
   those that are delegated to it.
5. Confirm the exclusion, as in [The cell
   failed](#the-cell-failed-confirm-its-exclusion-recover-then-readmit). Central then
   fences the Machines and starts them in other cells, and asks nobody in the lost cell.

Do not readmit such a cell. When nothing is on it any more, set its lifecycle to
`Draining`, then to `Retired`, and delete the ComputeCell. If you set the cell up again,
do so as a new cell with a new CA: with the key of the old one, somebody can still speak for
its hosts and administrators.

## NIC slots of interfaces added to a running instance

An interface added to a bound instance copy needs a NIC slot on its
grant's plugin in the host's record before anything consumes it. The cell
scheduler grows the instance's entry (a NIC grow; a NIC replace when the
grant's plugin changed) and only then labels the grant copy for the host,
so the computelet never sees it earlier. While the plugin has no free
slot, or the record is over its capacity in any dimension, or full, the
instance copy reports `InterfacesReserved=False` with reason `NoFit` and a
message naming the interfaces; the VM runs on without them, and the
scheduler tries again on the record's and the grants' changes and every
10 seconds. Once every interface holds a slot the condition turns True.

A removed interface is not gated. Its slot stays held until its grant copy
is gone (or no longer the instance's) and carries neither the host label
nor the computelet's finalizer; the scheduler then shrinks the entry.

## Uncertain operations and foreign machines

A host's inventory (`kubectl get host H -o yaml`, `status.inventory`)
lists what keeps its record's inventory quarantine on:

- `unresolvedOperations`: calls the computelet journalled whose effect is
  unknown, for example a `CreateMachine` whose answer was lost. Most
  resolve on their own: a create whose machine the runtime lists, a
  `Migrate` or `CancelMigration` whose attempt a machine of the call's id,
  Machine and epoch reports, in any phase, a `PrepareMigration` whose
  target reports a receive of its attempt, an `AttachVolume` whose volume
  the runtime lists on that machine and an `UpdatePower` that turned a
  machine on which it lists as on (both only at a runtime that promises
  safe retry of the call), an attachment released with the same key, and
  every migration call of a machine once its `DeleteMachine` succeeded. A
  `Promote` of a committed migration that is left open is never
  unresolved: it is repeated until it completes.
- `foreignMachines`: machines the runtime holds that no copy bound to the
  current incarnation, with an entry, explains. The computelet never stops
  or deletes them. A paused migration target that is the host's own, and
  one whose received guest is lost, are explained like any other machine.
- the `InventoryComplete` condition `False` with a journal reason
  (`JournalMissing`, `JournalMismatch`, `JournalUnreadable` or
  `JournalUnwritable`): the operation journal is not verified, so nothing
  tells which of the host's calls are uncertain. The scheduler quarantines
  the record `JournalMissing`, under a new nonce, even when it was
  cleared. The reason leaves only on a complete inventory of the current
  session that echoes that nonce, and the computelet reports one only
  once its journal is verified again. A lost journal is never replaced
  silently: the host Lease keeps naming it (`runtime.ectobase.dev/journal`)
  until a cell admin removes that annotation, after which the host's
  operator runs `ectobase-computelet journal init` and restarts the
  computelet. Before that, stop the host's machines and unmap their
  volumes: the new journal knows of no staged volume, so the computelet
  never unstages an earlier one, nor reports it released, and the storage
  provider's fence for it stands until the operator releases it there.

A quarantine of `UnresolvedOperations` alone still lets an execution
repeat an uncertain `Attach`, `Stage`, `CreateMachine`, `AttachVolume` or power-on exactly,
at an endpoint that lists it as safe to retry, while the record is not
`restorePending` and the current, complete inventory reports no foreign
machine. So it may repeat an `Attach` or a `Stage` that was answered, for an
attachment that the host has since this boot, while a call for the same VM is
uncertain: every pass begins with these, and comes to the uncertain call after
them. Any other inventory reason, `JournalMissing` included, blocks these
repeats too.

To resolve an entry the computelet cannot:

1. Find out what the runtime holds, for example by restarting the runtime
   provider and checking that no unit or process of the machine remains.
2. Stop the computelet: the command takes the host lock.
3. Run, on the host,
   `ectobase-computelet journal resolve --entry <id> --outcome absent|present --reason "<what you checked>"`.
   It appends an audit record (you, the time, the boot); the next
   inventory lists it under `resolutions`.
4. Start the computelet.

A foreign machine is removed by its operator through the runtime, never by
the cell; the next inventory no longer lists it.

### A host whose generation has ended

A host works under a name, its generation (`status.hostGeneration`), and takes
another one whenever it restarts. Only the host itself says that this name has ended
(`status.endedHostGeneration`), and it does so after a restore of the cell's etcd: the
Host then shows an older name than the host works under. A host that was lost keeps its
name. While the name has ended, nothing new starts on the host until it has
let go of everything and taken a new one, which it does by itself. Meanwhile
it reports `Ready=False/GenerationEnded`, and the message names the machines,
the attachments and the calls of unknown outcome that it still has.

It stays so if one of them is in no instance of the cell: what the host runs may be
a newer execution than the restored cell knows. Nothing ends it by itself. Shut
down the machines that the message names, through the runtime, and restart the
host: it takes a new name at once, and releases the attachments that its journal
still has from before. If you cannot restart it, resolve the entries as above.

**A `Host` that you delete while its machine still runs ends up like this too.** The
computelet registers it again, but what its VMs had there stays attached to the host, and
the cell no longer knows of it. **If it had VMs, the host takes no new ones until it was
restarted.** It shows that as `Ready=False/GenerationEnded`, with what it still has in the
message, for example `1 attachments`. The old VMs are recovered on other hosts as after any
host loss. So shut a host down before you delete its Host, or
restart it afterwards.

### A host without the newest CAs

A `Host` with `Ready=False`, reason `TrustBehind`, can migrate live, but its machine runtime
does not have the CAs that the cell counts on. Its VMs run on. The message names the two
numbers. They are times (Unix seconds), so only which one is larger means something. The
host is `Ready` again by itself with the first heartbeat after its runtime has the newer
CAs. Look at:

- the ConfigMap `ectobase-central-trust` in the namespace of the cell's release: its
  `number` is the one that the runtime has to report. The kubelet updates the files in a
  pod within about a minute.
- the runtime's log. The cloud-hypervisor provider reports 0 while one of its files is
  missing or of no use, and logs which: the Secret `ectobase-migration-<host>` has to be
  there, with a certificate of the group `ectobase:migration`.
- a runtime that takes its files from somewhere else than that ConfigMap: it never gets
  newer ones. Fix that, or switch its live migration off.

## A volume that is not authorized

A bound instance that stays `Ready=False/WaitingForAuthorization` waits for
its volume provider to authorize the host. The Machine's `VolumesAuthorized=False` names
the volume, and its reason is that of the `Authorized` condition of the grant in its cell.
`InstanceReady=False` says the same in its message. Core repeats the call, so most
causes clear on their own:

| Reason | What to do |
|---|---|
| `ProviderNotReady` | bring the storage provider's backend back |
| `HostNotAuthorized` | the host is fenced at the storage: release the fence with the provider's own procedure, once nothing of the old epochs runs there |
| `IntegrityIncident` | resolve the incident at the storage provider. If it was open before the Machine had a host, `HostScheduled=False` has this reason |
| `PreviousBindingNotRevoked` | wait: the provider still excludes the host the volume was authorized for before. If it stays, look at the provider |
| `ReleaseRequired`, `ReleaseUnsure` | an earlier holder of the volume has not let go, or not for sure ([below](#a-volume-that-its-last-host-did-not-let-go-of)). If core does not know that holder, recover the waiting Machine: its message names the epoch |
| `StaleHostIncarnation`, `StaleBindingRevision`, `BindingRevisionConflict` | not repeated: the grant needs another host binding. Recover the Machine by hand (`compute.ectobase.dev/recover=<epoch>`) if none comes |

A Machine that runs keeps its volumes, whatever the condition says.

### A planned move

A Machine moves because its host is drained (`spec.drain` of the Host), or because
somebody asks for it. Inside its cell the cell moves it by itself. Central moves it to
another cell: if its own has no place for it, or if you ask with the annotation
`compute.ectobase.dev/migrate`. `compute.ectobase.dev/migrate-cell` can name the cell. No
annotation names a host: the cell picks it. To get a VM off a certain host, drain that
host. (`compute.ectobase.dev/migrate-host` is gone: it is ignored.) Live or offline, the
course is the same, inside a cell and between cells:

1. The next instance is made first (`<machine>.e<next epoch>`). It only holds a
   place, on a host with room: `spec.reservation` says what its network and
   storage will need, and nothing is granted to it yet.
2. Once it has a host, the old one is stopped (offline), or its memory is sent
   (live).
3. The new one gets its network and its volumes, and runs.

If there is no place, the old instance is not touched. The Machine says so in
`Migration=False/RolledBack` ("no place for the target", with the reason of the
last cell that was asked), and it is tried again after a while for as long as the
drain lasts. In a drain the other Machines get their turns meanwhile: who looked for a
place longest ago goes first. While a Machine waits for its next turn it shows `Queued`
instead.

If the host of the new instance is lost while the old one is being stopped, the
move is taken back and the old one is powered on again. If the old one is
released already, the Machine gets another place at a new epoch: `Migration`
names the lost host and that epoch. The move is also taken back if the cell of the
new instance is disconnected before the old one is released.

If a delegated Machine is to go live to a cell that is lost before the guest was
sent, the Machine runs on where it is, and central takes back what it prepared.
There is nothing to confirm for it, unless the Machine's own cell is lost as well: its
next start may then wait for the exclusion of both, and `Recovery` names the cell that
is still open. It can go wrong in one way: `Migration` stays
`RollingBack` and says that the backend of a volume grant found somebody in the lost
cell who holds the volume. Central cuts nobody off then, and the Machine runs on.
Make sure that nothing of the lost cell runs, and
[confirm its exclusion](#the-cell-failed-confirm-its-exclusion-recover-then-readmit):
the volume is then taken from both cells, and the Machine starts anew. If the cell
comes back instead, central has it let go, and the Machine starts anew as well.

`--drain-concurrency` of `ectobase-controller-manager` (default 1) is how many
Machines of one cell leave a drained host at the same time. It counts for the
cell, not for the host: if two hosts of a cell are drained at once, they share it.
The others show `Migration=False/Queued`. Each of them takes room twice while it
moves, so a higher value needs more free room in the cells.

No time ends a move once its VM is told to stop. One that gets stuck there keeps its
turn, and at the default of 1 no other Machine leaves a drained host of that cell
meanwhile. The runtime ends a guest that does not react to the power button after its
graceful timeout, so what is left are a host or a backend that does not answer.

If central goes away while an offline move is `Stopping`, the VM stays off for as long
as that lasts, although the Machine's `spec.power` says `On`. This holds for a
move to another cell: the old one cannot tell this stop from the user's. There is nothing to do in
the cell. Bring central back: the move goes on, and the VM starts at its new place, or
at the old one if the move is given up. A move inside the cell does not need
central.

`Queued` with `waiting to move live` means that the Machine's own cell is not `Connected`,
or not `Trusted`: then the hosts of other cells may not know the CA of its hosts. The move
starts by itself once both are True. If the cell is cut off while the target is being made
ready in another cell, the guest stays where it is as well, and the message of `Migration`
says so; the time limit of the attempt still counts. A move within the cell goes on.

`Queued` for a drain says only how many Machines are on their way, or that others go first,
as a tenant reads it and the others may be another tenant's. To find the one that holds the turn, look for a Machine of the
cell whose `Migration` is `Stopping`. Its message names the host and what that still
has. Then go on as in the next section, or take its request back: end the drain of its
host, which works until its epoch is released.

### A new place for Machines

To move Machines without naming a target, annotate them in central. One command does
as many as its label selector names:

```sh
kubectl -n <namespace> annotate machines -l <selector> \
  compute.ectobase.dev/reschedule="$(date +%s)" --overwrite
```

The value is any text. Each value asks once, for the place that a Machine has then: a
Machine moves once, however long the annotation stays, and a new value asks again.
`status.reschedule` shows the value that was seen last and the epoch that it asks to
leave. A value that a Machine was created with asks for nothing. The annotation takes
the RBAC verb `recover`.

A Machine whose host works makes a planned move, as above: live if it can, never cut
off, and without a time limit. If it cannot leave, nothing forces it. All of the
Machines move at once, and each takes room twice meanwhile, so choose a selector that
fits the room that is left. If the cells hold the recovery back because
[many hosts are lost](#many-hosts-lost-at-once), a new value is your go-ahead.

### A Machine that waits for its last host to let go

An epoch whose host is alive ends by that host: its VM is stopped, everything the
host had of it is deleted, and the Machine goes on to its next epoch once the
host let go of all of it. That is how an offline move, a VM that terminated, a
host that answered another network binding, and a deleted Machine end their
epoch. An offline move can be taken back (remove its annotations)
until its guest is off, also while that shuts down, which has no time limit. After that
the end is final.

Meanwhile the Machine says which host it waits for, and for what:
`Recovery=False/Releasing`, or the message of `Migration` for a move. No time
ends this wait:

- When the host is declared `Lost`, the epoch is fenced by itself, and the Machine goes
  on.
- When the host let go of everything but
  [does not know whether every write arrived](#a-host-that-is-not-sure-of-the-last-writes),
  the epoch is fenced by itself as well.
- When the host is alive and does not let go, look at its computelet and at the
  plugin of the volume or interface. To give up on it, order the recovery of the
  Machine's current epoch (below), also for a Machine that is being deleted.

### A host that is not sure of the last writes

A volume plugin can let go of a volume and still not know whether every write that the
guest was told is done has arrived, for example because the last flush failed. It says so
(`ReleaseUnsure`), and will never know more. The Machine does not wait for anything better
when it moves, live or offline, inside a cell and between cells, when its VM ended by
itself, and when it is deleted:

1. Once the host let go of the rest too, the cell, or central for a move to another
   cell, fences the old epoch by itself (a Fence with the reason `ReleaseUnsure`). So no
   late write can come any more. The host stays in service.
2. The VM starts from its volumes, after a move at the place that it was moving to. If that
   is gone, it gets another. A live migration has failed then: the guest's memory is not
   used. A deleted Machine goes.

**The last writes that the guest was told are done may be missing in its volumes.** The
Machine says so:

| What happened | Where it shows |
|---|---|
| an offline move between cells | in the message of `Migration`, which is `Succeeded` or, if the VM got another place, `RolledBack` |
| a live move between cells | `Migration=False/RolledBack`, though the VM runs where it moved to |
| a move or a VM that ended, inside the cell | in the message of `Recovery=True/Recovered`, and as `LocalRecovery=True` on the assignment |
| a deleted Machine | only in the event. A Volume that is kept does not say it, so look for the event before you use that Volume again |

A Warning event on the Machine, `ReleaseUnsure` or `StartedAnew`, says the same and names
the host. Kubernetes keeps it for an hour by default. Check the guest's data, and look on
the host why the flush failed. While the Fence waits for a
backend, the Machine waits as well, and nothing of the new epoch can write.

A host that says nothing at all although it is alive is different: it may still write, so
the Machine waits for it, as above. So does a volume that is detached from a VM that runs
on ([below](#a-volume-that-its-last-host-did-not-let-go-of)).

A live migration does not wait for such a host. Its guest stands still, so the volume
provider cuts the old host off from the volume after `--handover-deadline`
([deployment.md](deployment.md)). If a delegated Machine moves to another cell, the cell that
it leaves does that after 5 seconds. The Machine goes on as described here: its VM starts
from its volumes where it moved to, and nobody waits for the old host any more, also not
when the Machine is deleted. The old grant in the cell says so with
`Ready=False/ReleaseUnsure`. It stays until its host lets go. Until then a drain of that
host does not end, so look at its volume plugin, or restart the host. An interface has no
such deadline: if the host does not let go of that either, the Machine waits.

A cell cannot cut off the last epoch of its range, the 1000th since central gave it the
Machine. If the host of that one is not sure, order the recovery of the Machine's epoch in
central (`compute.ectobase.dev/recover=<epoch>`).

### A delegated Machine that has no place

A delegated Machine that does not run, in a cell where no healthy host has room, does not
wait there: the cell gives it back at once, and central places it in another one
([deployment.md](deployment.md)). If it stays `Pending`, no cell has room.
`HostScheduled=False/Unschedulable` says what ruled each cell out. Make room in any of
them, or let the Machine's selector allow more cells. It then starts by itself.

While a cell cannot reach central's ectobase API, or its broker is down, it keeps such a
Machine and says `LocalRecovery=False/CentralUnavailable` on the assignment there. Bring
central or the broker back, or make room on a host of the cell. Either way it goes on by itself.

If it says `Recovery=False/BackingOff` with `NoRoom` while it is `Pending`, central counts
room in cells that do not take it, for example because the plugin of its volume fails or
is missing on the hosts there (look at `VolumePluginsReady` of the cells' `Host`s), or
because they have no room for its local ephemeral disk. Once that is well, the VM starts when the wait ends, at most 5 minutes later. To have it at
once, order the recovery of its epoch (`compute.ectobase.dev/recover=<epoch>`).

### A delegated Machine that waits in its cell

A delegated Machine ends its epochs in its cell by the same rules: a host that is
alive lets go itself, and only a lost one is cut off, or an epoch whose host is not sure
of the last writes. Its assignment says what it
waits for in `LocalRecovery=False` (the reasons are in
[deployment.md](deployment.md)). Five of them can stay:

- **`NoPlaceInCell`**: the host is drained, and no other host of the cell takes the
  Machine. Its VM is not touched, and central looks for a place in another cell. If
  there is none either, the Machine says so in `Migration=False/RolledBack`. Then
  check which cells its selector allows, make room, or end the drain. If several VMs have
  no place, they get this answer one after the other, about 30 seconds each (at the
  default `--drain-concurrency` of 1). One that says nothing yet waits for its turn.
- **`Stopping`**: the guest on a drained host does not stop. Shut it down from
  inside, or end the drain: until the epoch is released, that powers the VM on
  again. A Machine that is being deleted waits for its guest in the same way.
  `Recovery` in central then names the host, and the annotation that cuts it off.
- **`Releasing`**: the host does not let go. Look at its computelet and at the
  plugin of the volume or interface that the message names.
- **`InUse`**: a backend has an earlier holder on record that the cell does not
  know, or whose host does not answer. This can follow a restore of the cell's
  etcd: a restored record may lag behind what the cell had done. The backend
  refuses the new holder until the old one is gone, so there are never two
  writers. If the message names an epoch above the cell's range, that holder is the
  target of a live move to another cell that was given up, and it could write already.
  Its host lets go of it, or central ends it if that cell is Lost. If only that host
  is lost, it ends once the host is back: an order to recover the Machine does not
  help.
- **`DelegationEnded`**: a backend has ended the cell's right to a volume or
  interface, and central knows nothing of it. This should not happen. One way is
  known: a live move to another cell was given up, that cell took the Machine over
  all the same, and it let go again before central looked. `Migration` then says
  `RolledBack`, and the VM is down. Order the recovery, as below.

If it does not end, order the recovery of the Machine's epoch in central
(`compute.ectobase.dev/recover=<epoch>`, the message names the number). It cuts
off everything the cell was given for the Machine, and central starts it with a
new range.

A move that central orders waits for the guest as well. A `Stopped` counts for it
only if the host reported it after it was told to power off: a guest that ended by
itself before can still be started again.

Deleting only the central VolumeAttachment of a running delegated Machine does
not unplug the disk, as the cell cannot tell that from the start of a whole
deletion. Take the volume out of the Machine instead, or power the Machine off:
the host then lets the grant go.

### A Machine whose power off had to be forced

While the guest still runs, powering the Machine on again takes the power off
back. If neither the guest nor the storage answers, the runtime ends the machine's
process: the Machine shows `Pending` until that is certain, then `Terminated`, and
stays off. That machine does not start again, so the next power-on releases its
epoch and starts the Machine at the next one.

### Deleting a Machine

The volumes outlive the Machine, so its guest is shut down first, as for an
offline move: its power is turned off, and the epoch ends once its host says that
the guest has stopped. `Recovery=False/Stopping` says so meanwhile. A guest that
does not react to the power button costs the runtime's graceful timeout, 60
seconds by default, and is then ended. Nothing is waited for when the guest is
off already or was never started, when its host or cell is lost, or when you order
the recovery of the epoch (`compute.ectobase.dev/recover`), which is also the way
out if the host does not answer.

The guest still ends at once, and loses what it has not written to its volumes,
when:

- **the Machine is deleted while it migrates live**, until the migration ended or
  was rolled back. During one, the hosts decide between them where the guest runs,
  and a power off from outside would have to wait for that. Wait for the end of
  the migration, or cancel it (remove its annotations) and wait for
  `Migration=RolledBack`, and delete the Machine then;
- **its MachineInstance is deleted**: by hand, with the namespace, or by a
  deletion of the Machine with `--cascade=foreground`, for which the garbage
  collector deletes the instance first. Delete the Machines, without that option,
  and wait until they are gone before you delete a namespace.

A Machine whose guest's memory a live migration dropped (`Releasing`, reason
`MemoryDropped` in the message) starts again from its volumes, as nothing
else can continue it. The Warning event
`StartedAnew` on the Machine records it.

### A volume that its last host did not let go of

A storage backend that needs its hosts' word (see "Release statements" in
[deployment.md](deployment.md)) connects a volume to the next host, and lets a
grant go, only once the last host said that it let go. Until then a condition of
the execution's grant in the cell is False and names the host: `Authorized` on the grant that
waits for the volume, `Ready` on the grant that is being released. Its reason is
one of:

- **`ReleaseRequired`**: the host has not said it yet. It says so by itself once
  its computelet and its volume plugin run and the storage answers.
- **`ReleaseUnsure`**: the host let go, but writes that the guest was told are
  done may be missing in the volume. If the volume's Machine moved, ended or is being
  deleted, it [goes on by itself](#a-host-that-is-not-sure-of-the-last-writes). A volume that
  was detached from a running VM stays.

No time ends this wait. If the host does not come back, or you accept
`ReleaseUnsure`, order the recovery of the current epoch (`status.epoch`) of the
Machine that has the volume, or had it:

```sh
kubectl -n <namespace> annotate machine <machine> compute.ectobase.dev/recover=<epoch>
```

Only an operator can: it takes the verb `recover` on `machines`
([RBAC](deployment.md#rbac)), and a tenant is refused.

It fences the whole Machine, at the storage and at the network: every grant of the
epoch and of those before it, a grant that is being deleted too. The Machine then
starts again on its next epoch, or goes if it is being deleted.

There is no smaller order: to cut off a volume that was detached from a running
Machine and that the host does not let go of, the running Machine is recovered
too, so its guest restarts.

Two cases never end by themselves, and need the order although the host is
healthy:

- The backend refuses the statement because the plugin's certificate expired
  before the backend read it. A host writes its statement once and cannot repeat
  it. Keep the certificates of volume plugins valid for longer than the longest
  outage of a backend or of its provider.
- The volume plugin lost its state ([below](#a-plugin-that-lost-its-state)). A
  restart of the host does as well.

A Volume that is deleted while a Machine has it stays until that Machine lets it go,
with `Ready=False/InUse` and the Machine's name. After that no grant is left that could
say who still has it. If the backend has a holder even then, the Volume stays, with the
same reason and the backend's message, and the volume provider tries again. No Machine
can use the Volume any more, so core has no order that cuts the holder off: free it at
the backend.

A Machine that central has not placed yet shows an outage of the storage in
`VolumesReady=False` instead, naming the volume and the VolumePool:

- **`ProviderUnavailable`**: the volume provider runs, but its backend is not
  ready. Bring the backend back; the VolumePool's `Ready` condition says what
  failed.
- **`NoProvider`**: no volume provider serves the pool. Start it.

The Machine then goes on by itself. A Volume created during the outage is
placed on no pool until one is Ready: its own `Scheduled=False` says so, and
the Machine can name no pool.

### A volume that another Machine has

A Volume is one Machine's at a time. `status.holder` names it, and
`kubectl get volumes` shows it. The Machine keeps the Volume while it is powered off,
and when it moves. It lets it go once it is deleted, or no longer names the Volume, and
its host and the backend are done.

Another Machine that names the Volume meanwhile says `VolumesReady=False/VolumeInUse`,
with the holder's name, and starts by itself once the Volume is free. With "(releasing
it)" the holder is on its way out; if that takes long, see
[above](#a-volume-that-its-last-host-did-not-let-go-of).

Two Machines of which each has the disk that the other one wants wait for each other
until you take one of the disks off its Machine.

### A plugin that lost its state

The Host says `VolumePluginsReady=False/PluginStateLost` (or
`NetworkPluginsReady`) if a plugin has no record of an attachment that it made
since the host's last start. The host may still have the device, and it has no
true word on what was written. So the grant's copy stays held, the volume does
not move, and a statement `NEVER_STAGED` is not passed on.

1. Restart the host. It has no device after that, and the plugin begins with empty
   records by itself. It says of the volume that it is of an earlier boot, which is no
   clean end: the backend cuts the old client off by itself and releases the volume.
   An interface is done with this too.
2. If the Machine has to go on at once, order its recovery first, as above. The host
   keeps the old copy until it restarts.

### A volume grant that was deleted by hand

A guest that runs keeps its disks as long as its instance names them: a guest
that lost one disk and ran on would go on writing to the others, and what it
left on them would no longer be the state of one moment. Central therefore takes
a data volume out of the instance first, when a Machine drops it, names another
Volume in its place, or its central VolumeAttachment is deleted, and puts it back
with the next attachment.

Nothing does that for a grant copy that is deleted in the cell, or for a central
grant whose finalizers were removed by force. The instance then stays
`Ready=False/WaitingForGrants`, its message names the volume, and the guest runs
on with the disk. Power the Machine off and on: the host lets the old grant go
once the guest is stopped, and the guest starts with the volume again.
The boot volume is the exception: its grant stays (`BootVolumeInUse`) until the
epoch ends, by an offline move or a recovery.

A disk is never plugged into a guest that runs. A volume that a running Machine
got since, new or in place of another, is attached to its host, and the guest
gets it with the next power cycle; until then the instance is
`Ready=True/VolumeNotPlugged`, names it, and does not migrate live, only
offline. At power on every volume the Machine names is plugged before the guest
starts. One whose grant is not Ready holds the start back, and the instance
names it (`WaitingForGrants`).

The Machine shows what its instance waits for in `InstanceReady=False`, with the
instance's reason, and the epoch it speaks of at the start of the message. The
condition is absent while the instance is Ready.

## A Machine that is Paused

A live migration that fails can leave the guest standing still on its host. The
usual cause is storage that does not answer: the runtime cannot finish the
guest's outstanding writes, fails the migration, and cannot let the guest go on.
The Machine then shows state `Paused`, and its instance `Ready=False` with reason
`Paused` and the runtime's message. It keeps its host, its volumes and its
memory.

The host gets the guest to run again once the storage answers. Nothing else
happens by itself: no recovery, no fencing, and no new migration, also not for a
drain, whose Machine shows `Migration=Blocked` meanwhile. Look at the storage
first. If you cannot wait, set `spec.power: Off`, or move the Machine with the
annotations `compute.ectobase.dev/migrate-mode: Offline` and
`compute.ectobase.dev/migrate`. Both power the guest off, and lose what is only
in its memory.

## Many hosts lost at once

If more than half of a cell's hosts stop renewing their Leases, and more than one,
the cell has more likely lost its own network than its hosts, and the VMs still run
there. So no recovery starts in the cell, neither by central nor by the cell itself,
and nobody is cut off. Each Machine on a lost host says so:

- `Recovery=False/HostsLost`, with how many of the cell's hosts are lost;
- if its cell runs it, also `LocalRecovery=False/HostsLost`.

It goes on by itself once at least half of the hosts work: the Machines on the hosts
that stay away are recovered, and the VMs on the others never stopped. After a change
of the broker's leader it can also hold for a few seconds, until the new leader has
seen the hosts renew.

A drained host in such a cell still works, and its VMs run on. After 30 s, a Machine that
the cell runs says `NoPlaceInCell` and asks central for a place in another cell.

If the hosts do not come back, choose one:

- **They are gone for good:** delete their Hosts in the cell. Their Machines are
  recovered, and those of the other lost hosts as soon as no more than half of the
  hosts left are lost.

  ```sh
  kubectl delete host <host>
  ```

  A Machine can wait for your word first. Its cell cuts it off itself, and
  with the Host it lost the host's addresses. A storage that cuts off by address then asks
  for a confirmation: the Machine shows `Recovery=False/Fencing`, with the cell and the
  Fence there. Make sure that the host is off, and
  [confirm it](#confirming-that-a-lost-host-is-off) on that Fence, in the cell.

  If such a host comes back after all, boot it before it joins again: the cell knows
  nothing of its old VMs any more, so nobody ends them there
  ([foreign machines](#uncertain-operations-and-foreign-machines)).

- **Some Machines cannot wait, or all of them:** give them a new place, in central. One
  command does as many as its label selector names:

  ```sh
  kubectl -n <namespace> annotate machines -l <selector> \
    compute.ectobase.dev/reschedule="$(date +%s)" --overwrite
  ```

  This cuts off and recovers these Machines alone. The others wait on, also those on the
  same hosts: if a host comes back, it ends only the VMs that were recovered, and keeps
  the rest.

  Any value will do, but only a new one counts, set after the Machine showed
  `HostsLost`. An older one was the order for a planned move, and never cuts a host off.
  If central does not reach the cell, it cannot know that the hosts are lost: set another
  value once the ComputeCell is `Connected` again and the Machines show `HostsLost`.

  A Machine that was leaving its host already, and shows `Releasing`, takes no
  `reschedule`. If its host does not let go, annotate
  `compute.ectobase.dev/recover=<epoch>`: that cuts off this Machine too.

A host counts from the end of its Lease on, not only once it is Lost. So hosts that
vanish within one `hostGracePeriod` of each other are counted together. If they vanish
further apart, the first ones, up to half of the cell, are recovered as usual before
the rest is held.

## A network that cannot cut off a lost host

If the class of an interface requires host fencing and its provider cannot do
that, a Machine does not leave a lost host by itself. Its VM may still run
there, and a second one would have the same MAC and IP address. The Machine
shows `Recovery=False/HostFencingUnavailable`, and nothing of it is cut off, its volumes neither.

It goes on by itself once the host is back:

- If the host was only away, the VM never stopped, and stays.
- If the host rebooted, the Machine starts again, there or on another host.

`compute.ectobase.dev/reschedule` does not end the wait, as it says nothing of the
host. If the host never comes back:

1. Make sure that it is off.
2. Order the recovery in central. The message of the condition has the epoch. The
   volumes are cut off now, and with them everything else that can be:

   ```sh
   kubectl -n <namespace> annotate machine <machine> \
     compute.ectobase.dev/recover=<epoch>
   ```

3. [Confirm on the Fence](#confirming-that-a-lost-host-is-off) that the host is off.
   The Machine starts on another host then.

Such an order waits for your confirmation whatever central knows of the host, so
also right after a power failure that nobody noticed yet. It asks for it even if
the Machine never got as far as a host: central cannot rule that out.

**Do not order `recover` for a VM whose host works.** It cuts off the disk, but
nobody ends the VM on the host, and the recovery waits. Use
`compute.ectobase.dev/reschedule`: the host then ends the VM itself, and nothing
has to be confirmed. If the order is given already, drain the host, and
reboot it once its other Machines have left. Then confirm.

This takes the verbs `recover` on the Machine and `confirm-exclusion` on the Fence, also for a
Machine that its cell recovers by itself. If its whole cell is lost, the
[confirmation for the cell](deployment.md#a-cells-loss) is enough.

A provider that never said whether it can cut off a host has the Machine wait too, and
the message says so.

## A recovery that waits for the network

A lost host's Machine whose interface requires host fencing recovers only
after the network provider cut its interfaces off from the network there.
Otherwise the Machine shows `Recovery=False/FenceFailed` with `its interfaces
were not cut off from the network on the lost host`, and the cause:

- **`does not declare subject-fencing`**: you ordered the
  recovery although the [network cannot cut off the
  host](#a-network-that-cannot-cut-off-a-lost-host), or the provider stopped declaring
  it after the Fence was made. Only [your
  confirmation](#confirming-that-a-lost-host-is-off) helps, unless it declares it again.

A change of the class does not help: the interface keeps the policy it was
created with.

A Fence is about one Machine. The host's other Machines
keep the network until they are fenced themselves, so a host that is lost but
still runs may go on serving them.

`Enforced` does not prove that the interfaces were cut off on the lost host: the
class may not require it, or you confirmed the exclusion. The message of the
network provider's entry in the Fence's status says whether they were:

```sh
kubectl -n <namespace> get fence <machine>.e<epoch> -o yaml
```

A provider may fence the host as a whole. Such a host takes no new Machine that
needs the provider until that fence ends, even once it is back:
`HostScheduled=False/ProviderIneligible` names the provider, with
`OutstandingHostFence` as its reason. The provider's operations guide says
when a fence ends.

## A deleted host that never let go of an interface

Deleting a Host says that it does not come back under that name. It does not say
that its VM is off the network. So the host's hold on a network grant stays, on
the grant's copy in the cell and with it on the instance's copy, until the
interface was cut off. That happens by itself, as after any host loss, also while
the Machine is being deleted.

The cell refuses to drop the hold by hand, for a cell admin too. Two other
finalizers of a NetworkAttachment say that the interface is off the network. Nothing
checks that when you remove one by hand, so it is then your word for it, and the
interface's address may go to another VM while the old one still sends:

- `runtime.ectobase.dev/broker`, in central;
- `runtime.ectobase.dev/networkprovider`, in the cell, on a grant that the cell made
  itself for a delegated Machine.

While the hold stays, so does the old incarnation's allocation record. **A host
that registers again under the same name gets no VM until then**; under another
name it gets them at once. Nothing else waits for the hold: later epochs of the
Machine have objects of their own, and a cell has no namespaces to delete.

If central is gone for good, or the cell stays disconnected, nobody answers for the
copies that central delivered, and they stay. Nothing in the cell can end them, a
Fence there neither, as that covers delegated Machines only. Register the host
under another name. A delegated Machine is cut off by its cell, without central.

## A recovery that waits for the storage

`Recovery=False/FenceFailed` with `the lost host may still write` means: the
storage revoked the lost host's access to the volumes, but could not
establish that clients there have stopped writing, because the Fence names no
address it can cut off. No other host gets the volumes until you
[confirm that the host is off](#confirming-that-a-lost-host-is-off). Correct
the hosts' `--storage-address` as well.

## Confirming that a lost host is off

A Fence with `spec.hostExclusionRequired` waits until each provider that
needs it has excluded the host. If one cannot, it waits for your word. The
Machine's `Recovery` names the host on which the VM may still run, as far as
central knows it, and what is cut off already.

1. Make sure that the host is off, was rebooted since, or is disconnected
   from the storage and the network. Nothing checks this. If a machine still
   runs there, two write to the same volume, or use the same MAC and IP
   address.
2. Annotate the Fence with your evidence. Without a value the annotation
   confirms nothing:

   ```sh
   kubectl -n <namespace> annotate fence <machine>.e<epoch> \
     runtime.ectobase.dev/host-exclusion-confirmed="powered off, ticket 4711"
   ```

The providers then enforce the Fence, and the Machine recovers. What they cut
off already stays cut off. A cell's own Fence has the same annotation, in the
cell. Asking for the recovery with `compute.ectobase.dev/recover` does not
replace it: the `Manual` Fence of a lost host waits too, and on [a network that
cannot cut off a lost host](#a-network-that-cannot-cut-off-a-lost-host) that of any
other host as well.

## A network provider that was registered again

A NetworkPlugin that was deleted and created under the same name is another
provider. Grants of the earlier one show `Ready=False/NoProvider`; deleting
them, and any Fence that covers them, waits. Nobody can confirm any more
that their attachments are gone, so for each such grant:

1. Make sure at the earlier provider's backend that the attachment is torn
   down.
2. Remove the finalizer `runtime.ectobase.dev/networkprovider` from the
   grant.

New Machines are served by the new provider.

While no NetworkPlugin of the name exists, the provider can write nothing,
this message included: it logs the refused write and tries again, at last
every quarter of an hour or so.

## Removing a provider

Delete the Machines and Volumes it serves first, then uninstall it, and
delete its VolumePool or NetworkPlugin last: without the registration
central refuses the provider's writes, so its finalizer stays on every grant
and Volume that is left. If the registration is gone too early, create a
VolumePool again under its name with the same `identityRef`, and the
provider goes on; for a NetworkPlugin see
[above](#a-network-provider-that-was-registered-again).

## Restoring a cell's etcd

The cell detects no restore by itself: a restored record may claim to be
consistent while it lacks entries for machines that ran after the
snapshot. After **any** restore of the cell's etcd, this procedure is
mandatory, before anything else of the cell runs again:

1. **Establish the barrier.** Start the cell-apiserver only. As a cell
   admin, run:

   ```sh
   KUBECONFIG=cell-admin.kubeconfig hack/cell-restore-quarantine.sh "restored from <snapshot>"
   ```

   It sets `CellConfiguration` `spec.restore.phase` to `Establishing`
   (the broker then neither delivers nor reflects), sets `restorePending`
   on every `HostAllocation` (with an `InventoryPending` quarantine where
   the record has none), creates a quarantined, `restorePending` record
   for every Host without one, repeats until every Host is covered, and
   sets the phase to `Established`. It runs the `restore-quarantine`
   subcommand of `ectobase-cell-scheduler` (`CELL_SCHEDULER` names the
   binary). Every step is idempotent and lowers no barrier: if the script
   is interrupted, run it again. While `spec.restore` is present, every
   record the scheduler creates is `restorePending` too.
2. **Start the processes.** The broker resumes once the phase is
   `Established`. Each computelet starts a new session and reports a
   fresh inventory. The scheduler places nothing until its first sweep
   has classified every host.
3. **Reconcile.** Unexplained bindings become `MissingReservation`
   (repair them as above), unexplained machines `ForeignMachines`. A host
   that works under a newer name than the restored one says so by
   [ending the restored name](#a-host-whose-generation-has-ended).
4. **Resolve** with the host's operator wherever the evidence is
   incomplete: an unavailable runtime, an incomplete inventory, unresolved
   operations (`ectobase-computelet journal resolve`).
5. **Clear** `restorePending` per host as a cell admin. While a record is
   `restorePending` the scheduler keeps its quarantine standing: it drops
   each inventory reason whose evidence holds, but never the last reason,
   and never clears the quarantine. The cell refuses any clear of that
   quarantine, the scheduler's or an admin's, that does not also lower
   `restorePending`. The cell admits the restore clear only while the
   record is quarantined and that quarantine is clearable: the host is
   consistent, and the inventory of its current session is complete and
   echoes the quarantine's nonce. Clear the quarantine in the same write,
   or lower `restorePending` alone and let the scheduler clear the
   quarantine after. The scheduler can keep running throughout. When no
   record is `restorePending`, remove `spec.restore` from the
   `CellConfiguration`.

What this means for the guests that run: on a host that restarted, or
returned from a loss, after the snapshot was taken, the restored cell shows
the host's old name. The host ends that name and lets go of everything that
the cell's instances explain, so **the guests there that the cell still knows
are stopped**, and their Machines start again. Those that it does not know go on, and keep the host from taking
anything new, until you end them. On a host that still works under the name of
the snapshot, the guests run on.

If a host's journal was lost as well, run `ectobase-computelet journal init` and
then restart the host. Without its journal the computelet does not see that the
restored name is an old one, and would work under it.

A restored record admits no reservation, NIC grow or bind until step 5.
Until then the cell also gives no delegated Machine back to central for want of room, as
the Machine may run on one of its hosts without the restored cell knowing it. Such a
Machine waits, with `HostScheduled=False/AllocationQuarantined` on its execution. If the
cell still has no room after step 5, it gives the Machine back.
Skipping step 1 leaves the cell placing against records that may miss
running machines until the next sweep and inventory.

## Restoring central's database

A central that was only down and comes back with its data needs nothing:
its cells go on.

**Restoring central's database from an older backup is a disaster-recovery
operation.** Once it is activated, the restored central is authoritative
([Who decides](architecture.md#who-decides)): a Machine it does not
contain, because it was created after the backup, is shut down, and so is
an execution it knows only in an earlier epoch. Nothing recognizes a
restore, and no cell adopts or keeps such a VM on its own.

| Resource of a Machine the restored central does not contain | What should happen | This version |
|---|---|---|
| running VM, instance in the cell | shut down, removed | the cell's broker deletes the copy, the host stops the VM |
| ephemeral disk, host reservation | released after the teardown | released by the cell |
| persistent volume | kept, as orphaned | kept at the backend; nothing lists it |
| storage credential | revoked | **stays**, until an operator fences or removes it at the backend |
| network attachment | withdrawn | **stays announced**, until an operator removes it at the provider |
| IP and MAC address | released after the teardown or an exclusion | **stay leased**, so they are not reused |

The last three stay because a provider releases a grant when central
deletes it, and the restored central never had it. That errs on the safe
side: nothing is reused, but it needs cleaning up by hand.

The providers' records are not part of central's database. evpn keeps its
leases and address claims in Kubernetes objects of its own, and checks
them before it allocates; Ceph's are in the Ceph cluster. Restoring only
central's database frees nothing there. If a provider's records are rolled
back too, an address can be allocated again while a VM that is not stopped
yet still uses it: do not create Machines before every cell has converged.

**To preserve VMs created after the backup**, decide so before central is
activated. Stop central's controller manager
(`<release>-controller-manager`) and the broker of every cell
(`<release>-broker`, in the cell's cluster) before the restored API can be
reached, and keep a cell whose broker you cannot stop away from it. Then
compare each cell's `MachineInstance`s with central's: a copy whose label
`runtime.ectobase.dev/central-uid` is not the UID of the central instance
of its name is shut down as soon as that cell's broker runs. Meanwhile
running guests keep running, but nothing gated (a start, a new binding)
goes ahead. There is no tool yet that adopts such an instance; controlled
recovery is planned for [M6](roadmap.md#m6-engineering-preview).

Do not delete a volume at a backend because the restored central does not
know it: keep it until someone decides about it.
