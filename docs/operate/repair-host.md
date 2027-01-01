---
title: "Repair a host's records"
description: "Allocation records, the sweep and a host whose records do not fit"
---

# Repair a host's records

This page is for a host that is there, but takes no new VMs, because the cell does not know for sure what
runs on it. **Its VMs run on meanwhile, and VMs can still leave.** Most of these states end by themselves
with the next report of the host. Repair by hand only what stays.

Everything here is in the cell: use a cell admin's kubeconfig. `H` is the name of the host. Start with these
two, and then go by the table:

```sh
kubectl get host H -o yaml              # status.conditions, status.inventory
kubectl get hostallocation H -o yaml    # spec.quarantine, spec.restorePending
```

| What you see | Read |
|---|---|
| `spec.quarantine` on the HostAllocation, with any reason | [Why a record is in quarantine](#allocation-records-and-the-sweep) |
| the reason `MissingRecord`, `MissingReservation` or `EntryMismatch` | [Repairing an inconsistent host](#repairing-an-inconsistent-host) |
| the reason `ForeignMachines` or `UnresolvedOperations` | [Uncertain operations and foreign machines](#uncertain-operations-and-foreign-machines) |
| `InventoryComplete=False` on the Host with `JournalMissing`, `JournalMismatch`, `JournalUnreadable` or `JournalUnwritable` | [The operation journal is not verified](#the-operation-journal-is-not-verified) |
| `Ready=False/GenerationEnded` on the Host | [A host whose generation has ended](#a-host-whose-generation-has-ended) |
| `Ready=False/TrustBehind` on the Host | [A host without the newest CAs](#a-host-without-the-newest-cas) |
| `InterfacesReserved=False/NoFit` on an instance | [NIC slots](#nic-slots-of-interfaces-added-to-a-running-instance) |
| `spec.restorePending: true` | [Restoring a cell's etcd](restore.md#restoring-a-cells-etcd) |
| `Ready=False`, and the machine runtime does not answer | [When the machine runtime counts as down](hosts.md#when-the-machine-runtime-counts-as-down) |

## Why a record is in quarantine { #allocation-records-and-the-sweep }

Each registered host has a `HostAllocation` of the same name: the cell's record of what holds room on it. It
has an entry for each instance that is bound to the host, and for each place that is reserved. The cell binds
nothing to a host without an entry in its record.

If the record and the host do not agree, the record is quarantined. It then takes no new VM and no additional
interface, and the cell agent reports no room on the host. Running VMs keep running.

| `spec.quarantine.reason` | Meaning | Does it end by itself? |
|---|---|---|
| `InventoryPending` | The record is new, and waits for a first inventory of the host | Yes, with the next report of a computelet that runs |
| `UnresolvedOperations` | A call to the runtime or a plugin got no answer, and nobody knows what it did | [Mostly](#uncertain-operations-and-foreign-machines) |
| `ForeignMachines` | The runtime has a machine that nothing in the cell explains | [No](#uncertain-operations-and-foreign-machines) |
| `JournalMissing` | The host's operation journal is not verified | [Only if the journal can be read again](#the-operation-journal-is-not-verified) |
| `MissingRecord` | Instances are bound to the host, and it had no record. The scheduler made an empty one | [No](#repairing-an-inconsistent-host) |
| `MissingReservation` | An instance is bound to the host without an entry | [Only if the instance goes](#repairing-an-inconsistent-host) |
| `EntryMismatch` | An entry has other resources, another Machine or another network plugin than its instance | [Only if the instance goes](#repairing-an-inconsistent-host) |

`spec.quarantine.reasons` lists all of them if there is more than one. Each leaves on its own evidence. The
scheduler clears the quarantine once the last one is gone, except on a record with `restorePending`.

**How it is found.** The cell scheduler compares all records with all instances when it takes the lead, and
then every `--allocation-sweep-period` (10 minutes by default). It checks each difference again before it
quarantines anything. It places nothing until its first pass is over. Two metrics of the cell scheduler tell
you about it:

- `ectobase_cell_unallocated_bindings`: instances without an entry, at the last complete pass. Anything above
  0 needs the repair below.
- `ectobase_cell_snapshot_retries_total`: how often it had to read everything again. If this rises and no
  pass completes, the scheduler cannot get one consistent view of the cell's etcd.

Two more cases need nothing from you. A record of an earlier registration of the host is emptied and deleted
by the scheduler. An instance that is bound to an earlier registration counts as lost with it, and is
recovered.

## Repairing an inconsistent host

**You see** the reason `MissingRecord`, `MissingReservation` or `EntryMismatch`.

**It means** a bug, a restore of etcd or a direct write to etcd. ectobase does not repair it silently, as that
would hide the cause. If the instance in question goes away, the quarantine clears by itself. Else a cell
admin decides:

1. Look at the instances, and at what the quarantine says about them:

    ```sh
    kubectl get hostallocation H -o jsonpath='{.spec.quarantine.message}{"\n"}'
    kubectl get machineinstances -A -l runtime.ectobase.dev/host=H
    ```

2. For an entry that does not match (`EntryMismatch`), remove the entry from `spec.entries` first
    (`kubectl edit hostallocation H`). The cell refuses that as long as the entry may not go.

3. Decide for each instance without an entry:

    - **Keep it.** Add an entry to `spec.entries`. It has to repeat exactly what the instance has. The cell
      does not check whether there is room, so the record may become `Overcommitted`.

        ```yaml
        - instanceUID: <metadata.uid>
          epoch: <spec.epoch>
          instance:
            namespace: <namespace>
            name: <name>
          machineUID: <label runtime.ectobase.dev/machine-uid>
          resources: <spec.class.resources>
          interfaces:              # one for each interface of the instance
            - name: <its name>
              attachment: <its NetworkAttachment>
              plugin: <the network plugin of that NetworkAttachment>
          state: Bound
          adopted: true
        ```

    - **Remove it.** Delete its Machine, or have it moved, in the ordinary way.

4. Clear the quarantine, or wait until the scheduler does it:

    ```sh
    kubectl patch hostallocation H --type=json -p '[{"op":"remove","path":"/spec/quarantine"}]'
    ```

    The cell checks the whole host again, and refuses while anything is unexplained. It also needs an
    inventory that the host took after the quarantine, and a renewal of the host's Lease since the record was
    last written. If the refusal speaks of the inventory or the Lease, wait for the computelet's next report
    and try again.

5. It is over when `spec.quarantine` is gone.

## Uncertain operations and foreign machines

**You see** the reason `UnresolvedOperations` or `ForeignMachines`. The Host's `status.inventory` has the
details:

- **`unresolvedOperations`** are calls whose effect is unknown, for example a `CreateMachine` whose answer was
  lost. **Most of them end by themselves:** the computelet repeats the call where that is safe, or sees its
  effect in the runtime's list, or a later call settles it, such as a `DeleteMachine` that was answered. Some
  hold [only their VM](#a-call-that-holds-only-its-vm), and the host stays open.
- **`foreignMachines`** are machines that the runtime has and that no instance bound to the host explains.
  **They stay until you remove them.** The computelet never stops or deletes them.

### Remove a foreign machine

1. Find out what it is. After a restore of the cell's etcd it can be a VM that is newer than the restored
    record, and is in use.

2. Stop and delete it through the runtime on the host, never through the cell.
3. The next inventory no longer lists it, and the quarantine clears.

### Resolve an entry by hand { #resolve-an-entry-by-hand }

Do this for a call that stays in `unresolvedOperations`, and holds the host.

!!! danger "The outcome must be what you saw on the host"

    `absent` says that the machine or attachment does not exist and cannot come any more. If you say that
    while it is there, the cell gives its room away, and a VM or a device may stay on the host without
    anybody who knows of it. Nothing checks your answer.

1. Read the entry's number (`entry`), its call (`op`) and its target.
2. Find out what the runtime has. For example, restart the runtime provider, so that the old call cannot take
    effect any more, and check that no unit or process of the machine remains.

3. Stop the computelet. The command refuses to run beside it.

    ```sh
    # in the Kubernetes that the cell runs in
    kubectl -n <namespace> scale deployment <release>-computelet-H --replicas=0
    ```

4. Run this on the host:

    ```sh
    ectobase-computelet journal resolve --entry <entry> --outcome absent|present \
      --reason "<what you checked>"
    ```

    It writes down who did it and when. The next inventory lists that under `resolutions`.

5. Start the computelet again (`--replicas=1`). The entry is gone from `unresolvedOperations`, and the
    quarantine clears.

### A call that holds only its VM

A call without an answer closes the host for new VMs only if it may bring something that the host's record
does not count. The entry names the VM (`machineUID`, `epoch`) and, for an `Attach`, the interface's grant
(`attachment`).

| Call without an answer | Holds | Why |
|---|---|---|
| `AttachVolume`, `AttachInterface`, `UpdatePower` (power-on), `Migrate`, `CancelMigration` | its VM, while the record has that VM's entry | It acts on a machine that exists and that the record counts |
| `Stage` | its VM, the same | The volume belongs to a VM that the record counts |
| `Attach` | its VM, while the entry also counts that interface | The slot of the interface is taken already |
| `CreateMachine`, `PrepareMigration` | the host | Each makes a machine, which may be there or not |
| `Promote`, and any call whose VM has no entry any more | the host | Nothing counts what it may still bring |

However often a call about one VM hangs, that alone does not make the host not Ready.

**A call that holds only its VM ends without you.** If the user changes the VM meanwhile, this happens:

- **Power off:** the computelet sends the power-off even if the machine shows as off, and the VM is `Stopped`
  only after the answer. That ends the open power-on.
- **A volume or an interface is taken away:** the computelet sends `DetachVolume` or `DetachInterface` even if the
  runtime does not list the device.
- **Delete or move:** a `DeleteMachine` that was answered ends every open call of that machine.

That holds for a runtime that lists the call in `eri.ectobase.dev/safe-retry`. If yours does not:

- An open power-on stays in the list until the machine is deleted. It holds nothing but that VM. If it takes
  effect after the power-off, the guest starts and the computelet powers it off again. Its volumes are still
  held by this host then, as they are let go only after `DeleteMachine`.
- A volume whose `AttachVolume` is open, or an interface whose `AttachInterface` is, stays with the VM until the
  VM's machine is deleted, since the late call may still plug it in.

??? note "Which calls the computelet settles by itself"

    | Call | Settled by |
    |---|---|
    | `CreateMachine` | the runtime lists the machine |
    | `Migrate`, `CancelMigration` | a machine of the call's id, Machine and epoch reports the attempt, in any phase |
    | `PrepareMigration` | the target reports that it receives the attempt |
    | `AttachVolume`, `AttachInterface` | the runtime lists the device on that machine; only with safe retry of the call |
    | `UpdatePower` that turns a machine on | the machine is listed as on, if this is its only open one, or a later power-off was answered; only with safe retry of the call |
    | `Attach`, `Stage` | the same attachment was released; only with safe retry of the call, or once the host was restarted |
    | every migration call of a machine | its `DeleteMachine` succeeded |

    A `Promote` of a committed migration that is left open is never unresolved: it is repeated until it
    completes.

    While `UnresolvedOperations` is the only reason, the computelet may also repeat an uncertain `Attach`,
    `Stage`, `CreateMachine`, `AttachVolume`, `AttachInterface` or power-on exactly as it was, at an endpoint that lists it as
    safe to retry. The record must not be `restorePending`, and the current, complete inventory must report
    no foreign machine. On the way to that call it may repeat an `Attach` or a `Stage` of the same VM that
    was answered, for an attachment that the host has since this boot. Any other inventory reason,
    `JournalMissing` included, blocks these repeats.

## The operation journal is not verified

**You see** `InventoryComplete=False` on the Host with one of the reasons `JournalMissing`, `JournalMismatch`,
`JournalUnreadable` or `JournalUnwritable`. The record is quarantined as `JournalMissing` for all four.

**It means** that the file in which the computelet notes each call
(`/var/lib/ectobase/computelet/journal`) is not the one that the cell expects, or cannot be read or
written. So nobody knows which of the host's calls are uncertain. **It ends by itself only if the right
journal is back:** a full or unmounted disk that you repaired, for example. A lost journal is never replaced
silently. The host's Lease keeps naming it (`runtime.ectobase.dev/journal`).

1. Look at the disk under that directory. If you can bring the journal back, do that, restart the computelet,
    and stop here.

2. If a new machine has taken over the name of an old one, follow
    [After a host is gone for good](cleanup.md#after-a-host-is-gone-for-good) instead.

3. Drain the host if you can, stop the machines that are left on it, and unmap their volumes.

    !!! danger "Nothing may be left on the host"

        The new journal knows of no volume that is still staged there. The computelet never takes such a
        volume down and never reports it released, and the storage keeps the host cut off from it until
        somebody releases it at the storage. A restart of the host is the surest way.

4. Stop the computelet (`kubectl -n <namespace> scale deployment <release>-computelet-H --replicas=0`). While
    it runs, it writes the old name back. Then restart the machine runtime: a call that the computelet made
    before cannot take effect any more. The new journal knows of no such call.

5. If the journal is there but cannot be used, move its files away: no journal is made in a directory that has
    one.

6. As a cell admin, note the old name and take it off the Lease:

    ```sh
    kubectl -n ectobase-system get lease H -o jsonpath='{.metadata.annotations.runtime\.ectobase\.dev/journal}{"\n"}'
    kubectl -n ectobase-system annotate lease H runtime.ectobase.dev/journal-
    ```

7. Make a new journal, on the host:

    ```sh
    ectobase-computelet journal init --host-name H --cell-kubeconfig <kubeconfig of the host> --replacing <old name>
    ```

    The chart's Deployment also does this when it starts, without the note of what the journal replaces.

8. Start the computelet. `InventoryComplete` turns `True`, and the quarantine clears.

## A host whose generation has ended

**You see** `Ready=False/GenerationEnded` on the Host. The message names the machines, the attachments and the
calls of unknown outcome that the host still has.

**It means** that the host works under a name that is over. A host takes a name when it starts, its
*generation* (`status.hostGeneration`), and a new one after every restart. The name can end while the host
runs, in two ways:

- the cell's etcd was restored, and its Host shows an older name than the host works under;
- the Host was deleted by force while the machine ran, and the computelet registered it again. If it had
  VMs, the cell no longer knows what they had there, so the host takes no new ones until it was restarted.

Nothing new starts on the host until it let go of everything it got under the old name. **It does that by
itself for what the cell still knows**, and is then `Ready` again under a new name. The Machines start again,
there or on other hosts.

**It does not end by itself** if the message goes on naming something that no instance of the cell explains.
After a restore that may be a newer run than the restored cell knows, so nobody ends it for you.

1. Shut down the machines that the message names, through the runtime on the host.
2. Restart the host. It takes a new name at once, and releases the attachments that its journal still has
    from before.

3. If you cannot restart it, [resolve the entries by hand](#resolve-an-entry-by-hand).

To avoid this, [remove a host](remove-host.md#removing-a-host) in the order given there.

## A host without the newest CAs

**You see** `Ready=False/TrustBehind` on the Host, with "the machine runtime has bundle … of the CAs for live
migration, and the cell is at …".

**It means** that the host can migrate live, but its machine runtime does not have the CAs yet that the cell
counts on. Its VMs run on. **It ends by itself** with the first heartbeat after the runtime has them. The
kubelet updates the files in a pod within about a minute. The two numbers are times (Unix seconds), so only
which one is larger means something.

If it stays, look at:

1. The ConfigMap `ectobase-central-trust` in the namespace of the cell's release. Its `number` is the one that
    the runtime has to report.

2. The runtime's log. The Cloud Hypervisor provider reports 0 while one of its files is missing or of no use,
    and logs which. The Secret `ectobase-migration-<host>` has to be there, with a certificate of the group
    `ectobase:migration`.

3. Where the runtime takes its files from. If it is not that ConfigMap, it never gets newer ones. Fix that, or
    switch its live migration off.

## NIC slots of interfaces added to a running instance

**You see** `InterfacesReserved=False/NoFit` on an instance in the cell. The message names the interfaces.

**It means** that a running VM got an interface, and the host has no free slot on that network plugin, or its
record is full or over its capacity. The VM runs on without the interface. **It goes on by itself** once there
is a slot: the scheduler tries again on every change and every 10 seconds, and the condition turns `True`.

If it stays, take an interface of that plugin away from another VM on the host, or
[move the Machine](machines.md#a-new-place-for-machines).

A slot is free again once the interface's grant is gone, or its host let go of it.
