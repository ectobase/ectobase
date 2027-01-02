---
title: "Host devices"
description: "A proposal for assigning a whole GPU to a VM and letting another tenant use it safely afterwards"
---

# Host devices

!!! note "Proposal for discussion"

    Today [placement](../how-it-works/placement.md) counts CPU, memory and network slots.
    A label can steer a VM to a cell with GPUs. It cannot select a host there or reserve
    a GPU. The interfaces below do not exist yet.

Give a Machine one whole compute GPU first. The tenant picks a class. The cell picks the
card and reserves it together with the rest of the VM. The host gives it to the guest only
after the scheduler binds the execution to that host. **A device stays out of supply until
the host proves it is clean.** A replacement VM elsewhere can run before that proof arrives.

## What a class buys

An operator defines a versioned device profile, for example `compute.example.com/gpu-24g-v1`.
It fixes one guest-visible model, minimum usable memory, guest driver requirements,
isolation and reset rules, and any locality requirements. A replacement must meet the same
profile. A change to its meaning needs a new revision.

- A `MachineClass` asks for a profile and an exact positive count in a separate typed field.
  Initially allow one request with count one. CPU and memory stay in `resources`.
- Resolve the profile with the class into the first assignment. Carry the resolved requirements
  and revision into executions and later epochs, including recovery after a class edit or
  deletion. Retain the resolution for the Machine UID even when an older instance goes away.
  Without it, refuse a replacement that would silently read a different profile.
- The tenant sees what the VM needs. The class names neither a PCI address nor a provider.
  A host qualifies only if the device plugin **and** the machine runtime support that profile
  and guest configuration. Keep a working driver and the same guest-visible device model
  across an offline move. If that requires one runtime today, qualify only that runtime.

Use the ideas of device classes, complete inventory generations and exact-count requests from
[Kubernetes Dynamic Resource Allocation](https://kubernetes.io/docs/concepts/resource-management/dynamic-resource-allocation/).
Keep the reservation in the cell. An independent claim bound by a Pod scheduler would give
two schedulers a say over the same placement. If Kubernetes also uses the host, dedicate a
disjoint set of devices to each allocator.

## Which cards count

A host device plugin reports a complete inventory for one host UID and boot generation,
with a revision. For each unit it reports an opaque ID, profile revisions, model, health,
NUMA node, PCI functions, isolation and reset dependencies, and its current holder if any.
Keep physical addresses and serial numbers local to the host. A changed card at the same
address gets a new identity. A partial or stale report cannot add free units.

A unit includes every function that needs the same owner. For example, a GPU and its audio
function may occupy the same [IOMMU group](https://docs.kernel.org/driver-api/vfio.html).
Reserve that group even if the guest only sees the GPU. A [bus reset](https://github.com/torvalds/linux/blob/v6.18/include/uapi/linux/vfio.h#L679-L783)
can affect more devices. Include those dependencies in the unit or reject it. Exclude groups
that overlap a host driver in use, another plugin's pool or another unit. Require DMA isolation
and interrupt remapping. Reject an unknown isolation or reset scope.

Central sends cells the resolved requirements of current classes and every revision still
in use by a Machine, including a deleted class. Key demand, pending placements and the
cell's capacity report by these requirements. Otherwise an edit under the same class name
can send a replacement to a cell that has only the new model.

Count **complete fits for those requirements on each eligible host**, then sum them.
Two free cards on separate hosts have room for two one-card VMs, but no room for one VM
that needs both. Include CPU, memory and the profile's PCI and address-space requirements.
The number is an estimate. Machines of the same
class can have different disks, NICs and network plugins. Only the cell checks these
against the remaining slots on one host. Two classes may draw on the same pool.
Their counts cannot be added together.

## Reserve a unit and bind the execution to a host

1. The cell records the usable inventory revision and unit IDs in `HostAllocation` capacity.
   Keep the full hardware description in the host report. Withdraw unhealthy units from
   new placements without forgetting their holders. Old reports cannot overwrite a newer
   revision or release an entry.
2. The scheduler chooses a compatible free unit. The same conditional write takes its ID,
   profile revision and inventory revision with the execution UID, epoch, CPU, memory and
   NIC slots. Admission checks the record version, host incarnation, membership, exclusivity
   and capacity in that write. A race loses the entire reservation and tries again. A new
   reservation must fit the record's entry and byte limits, including managed fields.
   Cleanup must still fit a full record.
3. The scheduler binds the execution. A reservation for a move holds the target's place
   without preparing hardware. An unbound reservation can go back once binding is ruled
   out. Once bound, a lost reply could mean hardware is already in use.
4. The [computelet](../how-it-works/computelet.md) reads the execution, bound allocation,
   current host incarnation and grants past the cache before preparing and again before
   starting. The plugin checks the physical unit against that selection. If health or
   topology changes, the plugin refuses the selection. It never substitutes a card.
5. For a permanent mismatch before launch, settle any outstanding create. If the guest is
   proven absent, use the computelet's `NoFit` rejection. Release the host's grants and
   device binding before removing the finalizer. The scheduler can then try another host.
   If a guest could be running, settle its state first. For an existing guest follow the
   recovery rules below. A timeout alone never authorizes a second execution.

Start with guests that fit ordinary memory and CPU scheduling. If a profile needs pinned
CPUs, huge pages or locality, reserve the exact CPU set and page counts on the required
NUMA node in the same write before offering that profile. Check locked memory, guest MMIO
space, firmware and the PCI topology. Charge the guest PCI slots that the device needs
against the [current limit of 28 volumes and interfaces](../how-it-works/placement.md#why-no-room-is-given-away-twice).
A class that leaves no room for the boot disk cannot run. A later disk addition has to fit too.

## What the host proves

Give the host a device plugin beside the volume and network plugins. Use a host-local ERI
socket. A **device binding** identifies the plugin's grant of a unit to a single execution.
It is separate from the scheduler's decision to bind that execution to a host.

Roll out the new computelet and endpoints before admitting device requests. Require an
upgraded computelet for the host incarnation. Prevent older agents from taking the host
back while it has device allocations. Advertise the protocol on both endpoints. Use new
ERI operations for creation and power-on with devices. An older runtime taking over the
socket after a probe must reject the call as unknown. Do not retry on the old operations.
Persist the exact set of device binding IDs as part of the execution's identity. Reject a
different set on a retry and refuse the old power-on operation for that execution.

| Operation | Required evidence |
|---|---|
| Inventory | The plugin reports its incarnation, complete revision, available units and durable bindings. The runtime reports which bindings it holds. |
| Prepare | The computelet journals a unique device binding ID with host UID and generation, execution UID, Machine UID, epoch, profile revision and selected unit. The plugin persists exclusive ownership before changing a driver. It checks the group, prepares VFIO and returns an opaque handle bound to that request. |
| Create or restart | The runtime redeems the handle locally for exactly that binding, for example via a Unix socket carrying file descriptors. It verifies all functions before guest execution and reports the binding IDs it actually holds. Raw descriptors cannot be persisted in an ERI message. |
| Release | The plugin durably closes the binding to redemption. Drain in-flight handoffs. The computelet retires the execution at the runtime, including outstanding creates and power requests. Verify all VMM tasks have exited and all copies of the descriptors have closed. The plugin drains DMA, resets, sanitizes and checks health. It persists the result before acknowledging. Only a matching release permits reuse. |

Revoking a token cannot close a descriptor already handed out. Include copies in flight
on the Unix socket when proving that no holder remains.

An identical prepare returns the same binding. A different holder conflicts. Serialize prepare,
release and handle redemption per unit. A release that overtakes prepare records the retired ID
even if prepare never arrived. A delayed call cannot reopen that binding, reset its successor
or free a unit in a later generation. A repeat of a completed release returns its original result.
The computelet keeps the same request identity across a lost reply and reconciles the journal,
plugin and runtime inventories after restart. A powered-off Machine keeps its allocation.

On an unknown result, missing records or a failed reset, quarantine the affected unit. If its
scope is unknown, quarantine the host. Keep a durable exclusion for that hardware even if the
execution entry goes away. A reboot or a new Host UID alone cannot clear it. Readmit only
after reconciling all holders, proving isolation, sanitizing and passing the profile's health
check. Report the reason and the affected unit to the operator. The waiting Machine records a
reason and message in its status. A tenant can tell whether it waits for capacity, preparation
or cleanup without learning another tenant's identity.

## Moves and loss

- Offer this profile only in classes that allow offline moves. Block an explicit live move.
  `Auto` moves offline. For a [planned move](../how-it-works/migration.md), reserve a
  compatible destination before stopping the guest. The move loses GPU memory.
- With [external eviction](../operate/machines.md#machines-that-their-own-controller-replaces),
  a planned drain waits for the tenant's controller.
- On loss, follow the existing [recovery rules](../how-it-works/failure.md). A storage and
  network fence can make a new epoch safe elsewhere while the old VM still executes.
  It proves nothing about whether the old GPU is clean. A local compute GPU must have no
  independent route to shared data or external traffic. Any profile with such a route needs
  its own exclusion proof before recovery.
- Recovery waits for a compatible spare, including on an external-eviction Machine. Operators
  who need to tolerate loss of a host must leave enough compatible capacity on other hosts
  for its workloads. There is no implicit spare or fallback to a smaller device.

## Which hardware to qualify

| Candidate | Host and plugin | Hypervisor and core |
|---|---|---|
| First, one whole compute GPU | Begin with an isolated RTX 4090 for the [GPU comparison](https://github.com/ectobase/ectobase-provider-qemu/blob/e24ca0f51de0abdc4ae6d72097c42b32f63017ff12441c2a8efde5958d1eb8b0/docs/gpu-compatibility.md). Require model-specific proof of reset, memory sanitization and health before any tenant reuse. | Compare the same guest with Cloud Hypervisor and QEMU q35. Check BAR space, boot, driver initialization and a CUDA result. Only advertise a passing combination. |
| Several whole GPUs | Establish the actual [peer routing](https://docs.kernel.org/driver-api/pci/p2pdma.html) and reset scope of every pair. | Reserve a compatible set atomically. If peer DMA is requested, expose only verified peers in the guest topology. Counts alone are insufficient. |
| SR-IOV NIC VF or vDPA | The network plugin owns the pool and enforces network identity and fencing. Exclude its functions from general inventory. | Extend the existing ERI network device path. Charge each physical function or VF to only one allocator. |
| GPU VF, mediated device or vendor partition | Qualify each parent driver, partition type, sibling isolation, license, reset and cleanup separately. | Account for shared parent capacity and incompatible partitions. Verify the exact [driver and hypervisor combination](https://github.com/cloud-hypervisor/cloud-hypervisor/issues/7572). |
| Local NVMe controller | Dedicate the controller and all its namespaces. [Sanitization](https://nvmexpress.org/nvme-technology-solves-many-common-sanitize-operation-issues/) needs evidence beyond a controller reset. | Define data lifetime and loss first. Use a Volume for storage that must follow a Machine. |

The [RTX 4090 report](https://github.com/cloud-hypervisor/cloud-hypervisor/issues/9269)
compares an Ubuntu 24.04 guest with NVIDIA open driver 580.178.04. On Cloud Hypervisor
v51.1 and v54.0, `nvidia-smi` works but CUDA fails to initialize with heterogeneous memory
management (HMM) enabled at the default settings. Reserving 64 GiB of address space for
memory hotplug lets CUDA start. On QEMU q35, CUDA initializes in all 11 trials. The report
omits the QEMU version. The [L40S-1Q report](https://github.com/cloud-hypervisor/cloud-hypervisor/issues/7572#issuecomment-3676310646)
shows a working guest driver on QEMU with a mediated device. Neither report qualifies a
current ectobase host or proves safe reuse.

Both [Cloud Hypervisor](https://github.com/cloud-hypervisor/cloud-hypervisor/blob/v55.0/docs/vfio.md)
and [QEMU](https://github.com/qemu/qemu/blob/v11.1.2/docs/devel/vfio-iommufd.rst)
can assign PCI devices upstream. The ectobase providers still need the handoff above.
[Device migration](https://github.com/qemu/qemu/blob/v11.1.2/docs/devel/migration/vfio.rst)
depends on the exact hardware, driver and hypervisor. It also needs a paused receive,
an authorized promotion and proof that the old device cannot issue DMA. Keep it disabled.

## What would show this works

- Race two schedulers for one unit at one record revision. Only one reservation fits. Repeat
  during an inventory change, a class edit and a failed bind. No partial reservation may remain.
- Lose each reply, restart the plugin, computelet and runtime in turn, and deliver old prepares
  and releases after reuse. Verify one owner at most and no guest execution before authorization.
- Lose a host during a move. Recover with and without a spare, then readmit the old host.
  Verify fencing, quarantine and reset failures independently.
- On real hardware, verify that a second tenant sees none of the first tenant's data and that
  resetting the unit affects no other VM. Check the same workload on both kinds of host in a cell.
