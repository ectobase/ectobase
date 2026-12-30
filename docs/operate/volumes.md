---
title: "Volumes that wait"
description: "A volume without authorization, or one that an old host or another Machine still holds"
---

# Volumes that wait

This page is for a Machine that does not start because of a volume, and for a Volume that does not go
away. ectobase never lets a second host write to a volume, so it waits for whoever had it last. **Most
of these waits end by themselves**, for a volume whose Machine moved or ended after about 10 minutes at
the latest. Look here for the ones that do not.

| What you see | Read |
|---|---|
| `VolumesReady=False/VolumeInUse` on a Machine | [A volume that another Machine has](#a-volume-that-another-machine-has) |
| the reason `VolumeUIDMismatch` on a Machine | [Another Volume under the name](#another-volume-under-the-name) |
| `VolumesReady=False` with `ProviderUnavailable` or `NoProvider` | [The storage does not answer](#the-storage-does-not-answer) |
| `VolumesAuthorized=False`, or an instance with `Ready=False/WaitingForAuthorization` | [A volume that is not authorized](#a-volume-that-is-not-authorized) |
| the reason `ReleaseRequired` or `ReleaseUnsure` | [A volume that its last host did not let go of](#a-volume-that-its-last-host-did-not-let-go-of) |
| a deleted Volume that stays with `Ready=False/InUse` | [A Volume that cannot be deleted](#a-volume-that-cannot-be-deleted) |
| `LastWritesMissing=True` on a Volume | [A host that is not sure of the last writes](machines.md#a-host-that-is-not-sure-of-the-last-writes) |
| `VolumePluginsReady=False/PluginStateLost` on a Host | [A plugin that lost its state](#a-plugin-that-lost-its-state) |
| `WaitingForGrants`, `BootVolumeInUse`, `VolumeNotPlugged` or `VolumeDetachFailed` on an instance | [A guest and its disks do not match](#a-volume-grant-that-was-deleted-by-hand) |

A *grant* is the VolumeAttachment that gives one run of a Machine one volume. Central has it, and the
cell has a copy or its own. To see what the grants of a Machine wait for, in central or in the cell:

```sh
kubectl -n <namespace> get volumeattachments -o json | jq -r '.items[] | .metadata.name as $n
  | .status.conditions[]? | select(.status == "False") | "\($n): \(.type): \(.reason): \(.message)"'
```

## The storage does not answer

**You see** `VolumesReady=False` on a Machine that central has not placed yet. The message names the
volume and the VolumePool. **The Machine goes on by itself** once the storage is back.

| Reason | What to do |
|---|---|
| `ProviderUnavailable` | The volume provider runs, but its backend is not ready. Bring the backend back. The VolumePool's `Ready` condition says what failed |
| `NoProvider` | No volume provider serves the pool. Start it |

A Volume created during the outage is placed on no pool until one is Ready. Its own `Scheduled=False`
says so, and the Machine can name no pool.

## A volume that another Machine has

**You see** `VolumesReady=False/VolumeInUse` with the message "Volume … is held by Machine …". **The
Machine starts by itself** once the Volume is free.

A Volume is one Machine's at a time. `status.holder` names it, and so does `kubectl get volumes`. That
Machine keeps the Volume while it is powered off, and when it moves. It lets it go once it is deleted, or
no longer names the Volume, and its host and the backend are done.

- **The message ends with "(releasing it)":** the holder is on its way out. Wait. If it takes long, see
  [A volume that its last host did not let go of](#a-volume-that-its-last-host-did-not-let-go-of).
- **It does not:** the holder still wants the Volume. Delete that Machine, or take the Volume out of its
  spec.
- **Two Machines each have the disk that the other one wants:** they wait for each other until you take
  one of the disks off its Machine.

## Another Volume under the name

**You see** the reason `VolumeUIDMismatch`: on `DelegationReady` before the first start of a Machine, on `VolumesReady`
later, and on `Recovery` if central wants to start it again. The message has both UIDs:

```text
volume root: Volume web-root has the UID 0f7e6a52-…, and the Machine expects 6c1f0f6e-…
```

**It means** that the Machine names a Volume together with its UID (`volumeUID`), and the Volume that has the name now
is another one. It was deleted and made again, or the UID is wrong. The Machine does not take it, so another Machine
can. **This does not end by itself.** Only a restore can bring a UID back.

- **A disk that is not the boot disk:** take it out of `spec.volumes`, or correct its `volumeUID`. The VM runs on without
  it. If it had the old Volume, and somebody took that one away by force, the VM has lost the disk.
- **The boot disk:** make the Machine anew, as the entry of its boot disk is fixed. A VM that runs goes on with the
  old disk until central has to start it anew.

An apply or update with a client that does not know `volumeUID` removes it from a disk, and with it the protection.
For the boot disk the API refuses that. A patch leaves it alone.

## A volume that is not authorized

**You see** `VolumesAuthorized=False` on the Machine. Its message lists each volume the
provider refuses and why. Its reason is that of the first refusal. Check the `Authorized`
condition on each grant in the cell. If the instance needs the volume to start, it shows
`Ready=False/WaitingForAuthorization`, and the Machine's `InstanceReady=False` repeats that.

**It means** that the Machine has a host, and the volume provider does not let that host use the volume
yet. **ectobase asks again by itself, so most causes clear on their own.** A running
Machine keeps the disk attached. Whether it can still read or write depends on the storage.

Once the backend grants the host access to an active disk, the cell normally checks it
again in five to six minutes. An integrity incident at the backend can take that
long, plus queue and processing time, to show up as `Authorized=False/IntegrityIncident`
on the grant of a running Machine. An incident that clears between checks can go unseen.
If you remove access by hand at the storage, it can take just as long to get it back.

To check more often, set `--grant-refresh-interval` on `ectobase-volumeprovider`.
Each wait adds up to 20 percent at random. For example, `10s` gives ten to twelve seconds.

The cell still reacts to changes to the grant and to the host's storage addresses. After
the cell side of the provider sees the endpoint fail a check, the first successful check
queues the grants again, even if central is away. An outage between checks can go unseen.
`--resync-interval` still sets the normal interval between endpoint checks and retries of
temporary refusals. No wait releases a disk.

| Reason | What to do |
|---|---|
| `ProviderNotReady` | Bring the storage provider's backend back |
| `HostNotAuthorized` | The host is cut off at the storage. That ends by itself once the host let go of the old runs. If it stays, see [A Fence that stays](fences.md#a-fence-that-stays) |
| `PreviousBindingNotRevoked` | Wait: the provider still excludes the host that the volume was authorized for before. If it stays, look at the provider |
| `ReleaseRequired`, `ReleaseUnsure` | An earlier holder of the volume has not let go, or not for sure. See [the next section](#a-volume-that-its-last-host-did-not-let-go-of). If ectobase does not know that holder, recover the waiting Machine: its message names the epoch |
| `IntegrityIncident` | Resolve the incident at the storage provider. If it was open before the Machine had a host, `HostScheduled=False` has this reason |
| `StaleHostIncarnation`, `StaleBindingRevision`, `BindingRevisionConflict` | **Not repeated:** the grant needs another host binding. If none comes, [order the recovery of the epoch](machines.md#order-the-recovery-of-an-epoch) |

## A volume that its last host did not let go of

**You see** one of these reasons on a grant in the cell, with the name of the host. It is on `Authorized`
of the grant that waits for the volume, or on `Ready` of the grant that is being released:

- **`ReleaseRequired`**: the host has not said yet that it let go. It says so by itself once its
  computelet and its volume plugin run and the storage answers.
- **`ReleaseUnsure`**: the host let go, but writes that the guest was told are done may be missing in the
  volume.

**It means** that the storage backend needs its hosts' word, as Ceph does. It connects the volume to the
next host only once the last one said that it let go
([Release statements](certificates.md#release-statements)).

**What to do** depends on the Machine that had the volume:

| That Machine | What happens |
|---|---|
| moved, ended or is being deleted | **It ends by itself**, after [10 minutes](machines.md#a-machine-that-waits-for-its-last-host-to-let-go) at the latest, and [at once](machines.md#a-host-that-is-not-sure-of-the-last-writes) for `ReleaseUnsure` |
| runs on, and the volume was detached from it | **It does not end by itself.** See below |

To wait for nothing, [order the recovery of the current
epoch](machines.md#order-the-recovery-of-an-epoch) of the Machine that has the volume, or had it. That
cuts off the whole Machine, at the storage and at the network: every grant of the epoch and of those
before it, a grant that is being deleted too. There is no smaller order. A tenant cannot give it, as it
takes the verb `recover`.

### A volume that was detached from a VM that runs on

The VM runs on, and nobody is cut off for that volume. The cell cuts the old use of the volume off with
the VM's next start, and another Machine can use it then. The last writes to it may be missing.

1. Give the VM a new start, in one of two ways:
    - Order a new place for it
      ([`compute.ectobase.dev/reschedule`](machines.md#a-new-place-for-machines)). This works at any
      time. The VM moves offline, also if it could move live, and is off until the host let go or its 10
      minutes are over.
    - Power it off and on. If the host has said nothing at all (`ReleaseRequired`), do that no earlier
      than 10 minutes after you detached the volume. Before that the VM goes on as it was, and the volume
      stays in use.

2. The volume is free when its `status.holder` is empty (`kubectl get volumes`).

A restart from inside the guest does not count. Either way the VM begins a new run, so its disks of the class
`local-ephemeral` are made again from their image. Without a detached volume they stay when the VM is powered
off and on.

### A host that never lets go although it is healthy

Its time then runs out, and it is cut off. There are two known causes:

- **The plugin's certificate expired** before the backend read the statement. The backend refuses it, and
  a host writes its statement once and cannot repeat it. Keep the certificates of volume plugins valid
  for longer than the longest outage of a backend or of its provider.
- **The volume plugin [lost its state](#a-plugin-that-lost-its-state).** A restart of the host has the
  same effect.

### A deleted Machine that was moving to another cell

This is rare: the new host was lost during a live move, the storage gave it the volume all the same, and
it does not come back. `Recovery` then says that the Machine waits for the cell that it was to move to,
and names the annotation `compute.ectobase.dev/recover`.
[That order](machines.md#order-the-recovery-of-an-epoch) also ends what the move had prepared or taken in
that cell. The volume is free afterwards.

## A Volume that cannot be deleted

**You see** a Volume that is being deleted and says `Ready=False/InUse`. `kubectl get volumes` shows
`Deleting` in `PHASE`, and who has it in `HOLDER`. `ectoctl status` of that Machine notes that the data of the disk
goes with the VM.

- **The message says "being deleted, once Machine … has let it go":** the Volume stays until that Machine lets it go. Then it goes by itself.
  Until then nothing changes for the Machine: it can be powered off and on, it moves, and it is recovered, with
  the disk. No other Machine gets the Volume. **A deletion cannot be taken back.** The data is deleted once
  the Machine is deleted or no longer names the Volume. Copy what you still need before that, from inside the VM.
- **The message begins with "deleting volume:"** and has the backend's words: no Machine has the Volume any more, but the backend still has a holder
  on record. The volume provider tries again by itself. If the holder stays, free the volume at the
  backend. ectobase has no order that cuts the holder off, as no Machine can use the Volume any more.

Make sure that nothing uses the volume before you free it there: the data is deleted next.

## A plugin that lost its state

**You see** `VolumePluginsReady=False/PluginStateLost` on a Host (or `NetworkPluginsReady` for a network
plugin).

**It means** that the plugin has no record of an attachment that it made since the host's last start. The
host may still have the device, and nobody can say truly what was written. So the grant's copy stays held,
and the volume does not move. **This does not end by itself: restart the host.**

1. If the Machine has to go on at once,
    [order its recovery](machines.md#order-the-recovery-of-an-epoch) first. The host keeps the old copy
    until it restarts.

2. Restart the host. It has no device after that, and the plugin begins with empty records by itself. It
    says of the volume that it is of an earlier boot, which is no clean end: the backend cuts the old
    client off by itself and releases the volume. An interface is done with this too.

3. `VolumePluginsReady` is `True` again, and the grant goes.

## A guest and its disks do not match { #a-volume-grant-that-was-deleted-by-hand }

Three rules are behind these cases:

- **A guest that runs gets a new disk within seconds**, if the machine runtime of its host lists `AttachVolume` in
  `eri.ectobase.dev/safe-retry`. With another runtime the disk arrives with the next power cycle.
- **A guest that runs keeps every disk that its instance names**, also if the grant goes. A guest that lost
  one disk and ran on would go on writing to the others, and what it left on them would no longer be the
  state of one moment.
- **The trouble of a disk that comes or goes stays with that disk while the guest runs.** The instance stays
  `Ready=True` and says what the disk waits for. The VM can be powered off, moved offline and recovered as
  without the disk. A live move waits up to a minute for a disk that comes, and 10 seconds for one that goes.
  After that it is refused until this is settled. **A guest that starts needs every disk.**

**`status.volumes` of the Machine says it for each disk:** whether the VM has it (`attached`), its serial number
in the guest (`serial`), and what it waits for (`message`). A disk that was removed stays in the list until its host
has let go of it, so one that does not leave the VM is seen there. `ectoctl status` shows the same.

```sh
kubectl -n <namespace> get machine <name> -o json | jq '.status.volumes'
```

On Linux the guest finds a disk as `/dev/disk/by-id/virtio-<serial>`. `attached` says that the VM has the disk, not
that the guest uses it. While central does not hear from the cell, the list is as old as the rest of the status.

If a disk added to a running VM says `attached: true` and the guest still cannot find it,
check [whether the host saw the guest driver activate it](machines.md#a-disk-or-interface-that-the-guest-does-not-see).

The Machine shows what its instance waits for in `InstanceReady=False`, with the epoch at the start of the
message. The condition is absent while the instance is Ready, so look at `status.volumes` or at the instance for the two
cases with `Ready=True`.

| Instance condition | Meaning | How it ends |
|---|---|---|
| `Ready=True/VolumeNotPlugged`, and the message says "arrives with the next power cycle" | The Machine got a volume while it ran, and the machine runtime of its host cannot give it to a guest that runs. The volume is attached to the host. Until the guest has it the Machine moves only offline | Power the Machine off and on |
| the same, and the message says what the volume waits for | Its host cannot stage it or plug it yet: the storage is away, the grant is not Ready or not authorized, the host has no room, its volume plugin is out, the VM has no free slot or migrates, or the guest still has another disk of that name | By itself, once the cause is gone. The host looks again after 1 second at first, and later every 10 seconds. **Do not power the Machine off meanwhile:** it would not start without the volume. You can take the volume out of the spec again |
| `Ready=True/VolumeDetachFailed` | A volume was taken from the Machine while it runs. The guest has not let go of the disk, or the host cannot unstage it. The message says which. The Volume stays held | By itself, once the guest or the storage lets go. If the guest never does, power the Machine off: its disk is then unplugged |
| `Ready=False/VolumeDetachFailed` | The same, and the guest does not run. It starts only after that | By itself, once the host let go of the volume |
| `Ready=False/WaitingForGrants`, the guest runs | The grant of a disk that the guest has was deleted by hand in the cell, or lost its finalizers by force in central. The guest runs on with the disk | Power the Machine off and on. The host lets the old grant go once the guest is stopped, and the guest starts with the volume again |
| `Ready=False/WaitingForGrants`, the guest does not run | A volume that the Machine names is not Ready. Every volume is plugged before the guest starts, so this one holds the start back | By itself, once the grant is Ready |
| `Ready=False/BootVolumeInUse` | The grant of the boot volume was removed | An offline move or a recovery. The grant stays until the epoch ends |

**To take a data volume from a Machine, take it out of the Machine's spec.** Its instance then no longer
names the volume, and the host lets the grant go. Deleting a VolumeAttachment by hand, in central or in
the cell, does not do that.
