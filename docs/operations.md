# Operating a cell

This page covers what a cell admin does when a cell's allocation records
and its bindings disagree. The design is
`cell allocation and fencing design` §4.11 and §4.17.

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
| Retired | the record is of an earlier incarnation | the scheduler releases its entries and deletes it once its lost-host quarantine has passed |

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
instance was deleted), under the same checks. It never adopts.

## Releasing a lost-host quarantine

A record whose Host was deleted or recreated keeps
`spec.lostQuarantineUntil`, and the name takes no new work until it has
passed. After you have verified that the previous incarnation's external
effects (storage access, network identity) are fenced, you may lower it,
with the reason on the record:

```sh
kubectl annotate hostallocation H runtime.ectobase.dev/quarantine-release-reason="<why>"
kubectl patch hostallocation H --type=merge -p '{"spec":{"lostQuarantineUntil":null}}'
```

Only a cell admin may lower it, and the write must carry the annotation.
