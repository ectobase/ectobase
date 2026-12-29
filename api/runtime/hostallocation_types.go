// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package runtime

import (
	"encoding/json"
	"math"
	"slices"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

// MaxAllocationEntries is the most entries that a HostAllocation has: 512.
const MaxAllocationEntries = 512

// MaxAllocationBytes is the byte budget of a HostAllocation: a record whose serialized size, its managedFields included,
// exceeds it takes no new reservation or NIC slot, though it still
// releases, is quarantined and follows its Host. With one entry of
// MaxInstanceInterfaces beyond it, a record stays well under etcd's 1.5 MiB
// request limit.
const MaxAllocationBytes = 512 << 10

// MaxEntryBytes bounds one entry of MaxInstanceInterfaces interfaces, with
// its managedFields: the headroom a record keeps below MaxAllocationBytes
// to be offered for a placement (AllocationFull).
const MaxEntryBytes = 8 << 10

// MaxInstanceInterfaces is the most interfaces an instance copy has, so
// the most NIC slots one allocation entry holds.
const MaxInstanceInterfaces = 16

// AllocationBytes is the serialized size of a record (its served form,
// v1alpha1, for the budget) as it is written, its
// managedFields included.
func AllocationBytes(obj any) int {
	raw, err := json.Marshal(obj)
	if err != nil {
		return math.MaxInt
	}
	return len(raw)
}

// QuarantineReason is why a HostAllocation is quarantined: ectobase is not sure what the
// host really has, so nothing new is placed there.
type QuarantineReason string

const (
	// QuarantineInventoryPending: the record is new, and the host has not sent a complete
	// inventory since.
	QuarantineInventoryPending QuarantineReason = "InventoryPending"
	// QuarantineForeignMachines: the host has a VM that the record does not explain.
	QuarantineForeignMachines QuarantineReason = "ForeignMachines"
	// QuarantineUnresolvedOperations: the host made a call to its runtime of which nobody
	// knows whether it took effect.
	QuarantineUnresolvedOperations QuarantineReason = "UnresolvedOperations"
	// QuarantineJournalMissing: the operation journal of the host is missing or cannot be
	// used, so nobody knows whether there are such calls.
	QuarantineJournalMissing QuarantineReason = "JournalMissing"
	// QuarantineMissingRecord: an instance was bound to the host while there was no
	// record.
	QuarantineMissingRecord QuarantineReason = "MissingRecord"
	// QuarantineMissingReservation: an instance that is bound to the host has no entry.
	QuarantineMissingReservation QuarantineReason = "MissingReservation"
	// QuarantineEntryMismatch: an entry says something else than the instance that it
	// belongs to.
	QuarantineEntryMismatch QuarantineReason = "EntryMismatch"
)

// QuarantineReasons are the reasons a record is quarantined for.
var QuarantineReasons = []QuarantineReason{QuarantineInventoryPending, QuarantineForeignMachines, QuarantineUnresolvedOperations,
	QuarantineJournalMissing, QuarantineMissingRecord, QuarantineMissingReservation, QuarantineEntryMismatch}

// InventoryQuarantine reports whether reason is an inventory quarantine
// (no gated operation runs), not an allocation one.
func InventoryQuarantine(reason QuarantineReason) bool {
	switch reason {
	case QuarantineInventoryPending, QuarantineForeignMachines, QuarantineUnresolvedOperations, QuarantineJournalMissing:
		return true
	}
	return false
}

// AllocationState is the state of an entry.
type AllocationState string

const (
	// AllocationReserved: the place is reserved, and the instance is not bound yet.
	AllocationReserved AllocationState = "Reserved"
	// AllocationBound: the instance is bound to the host.
	AllocationBound AllocationState = "Bound"
)

// The conditions of a HostAllocation and their reasons. The API server of the cell sets
// them with every write.
const (
	// ConditionOvercommitted reports whether the entries take more than the host has, for
	// example after its capacity was lowered.
	ConditionOvercommitted = "Overcommitted"
	// ConditionAllocationConsistent is False while the record is quarantined, with the
	// reason of the quarantine.
	ConditionAllocationConsistent = "AllocationConsistent"

	ReasonWithinCapacity = "WithinCapacity"
	ReasonOvercommitted  = "Overcommitted"
	ReasonConsistent     = "Consistent"
)

// +genclient
// +genclient:nonNamespaced
// +genclient:noStatus
// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// HostAllocation is the record of what is given out on one host: how much the host has,
// and one entry for each instance that takes some of it. It has the name of the Host. The
// host scheduler places by it, and the host starts nothing that has no entry.
//
// Only a cell has it, whose API server derives the status with every write.
type HostAllocation struct {
	metav1.TypeMeta
	metav1.ObjectMeta

	Spec   HostAllocationSpec
	Status HostAllocationStatus
}

// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// HostAllocationList is a list of HostAllocation objects.
type HostAllocationList struct {
	metav1.TypeMeta
	metav1.ListMeta

	Items []HostAllocation
}

// HostAllocationSpec is what the host has and what is given out.
type HostAllocationSpec struct {
	// HostUID is the UID of the Host. A Host that is created again gets a new record.
	HostUID types.UID
	// Capacity is what the Host reports to have.
	Capacity AllocationCapacity
	// Quarantine, if set, keeps anything new off the host. It goes once the evidence is
	// there that the record is right.
	Quarantine *AllocationQuarantine
	// RestorePending: the cell's etcd was restored from a backup, and nobody has checked
	// the record against the host yet. Nothing new is placed on the host. Only an
	// administrator of the cell removes it, at the end of the restore.
	RestorePending bool
	// ForeignUsage is what the host has in use without an entry, as its inventory says.
	ForeignUsage ForeignUsage
	// Entries are the instances that have a place on the host, 512 at most. An entry is
	// known by the instance's UID and epoch.
	Entries []AllocationEntry
}

// AllocationCapacity is what a host has.
type AllocationCapacity struct {
	CPU    resource.Quantity
	Memory resource.Quantity
	// NICs is how many interfaces each network plugin takes. 0 means none.
	NICs map[string]int64
	// UnlimitedNICs are the network plugins that take any number. A plugin in neither list
	// takes none.
	UnlimitedNICs []string
	// HostResourceVersion is the version of the Host that this was read from.
	HostResourceVersion string
}

// AllocationQuarantine is why a record is quarantined, and since when.
type AllocationQuarantine struct {
	Reason QuarantineReason
	// Reasons are all of them. Each stays until there is evidence against it. If the list
	// is empty, reason is the only one.
	Reasons []QuarantineReason
	Message string
	Since   metav1.Time
	// InventoryNonce is random, and new with each reason that is added. An inventory ends
	// the quarantine only if it repeats this value, so an older one does not.
	InventoryNonce string
}

// All are q's reasons (Reasons, or Reason alone), Reason first.
func (q *AllocationQuarantine) All() []QuarantineReason {
	if q == nil {
		return nil
	}
	if len(q.Reasons) == 0 {
		return []QuarantineReason{q.Reason}
	}
	return q.Reasons
}

// Has says whether q holds reason.
func (q *AllocationQuarantine) Has(reason QuarantineReason) bool {
	return slices.Contains(q.All(), reason)
}

// InventoryQuarantined says whether q holds an inventory reason: no gated
// operation runs, but the exact repeat of an unresolved
// operation under UnresolvedOperations alone.
func (q *AllocationQuarantine) InventoryQuarantined() bool {
	return slices.ContainsFunc(q.All(), InventoryQuarantine)
}

// ForeignUsage is what a host has in use without an entry.
type ForeignUsage struct {
	// NICs counts the interfaces in the host's foreignAttachments by network plugin.
	NICs map[string]int64
	// InventorySession is the sessionUID of the inventory that says so.
	InventorySession  string
	InventorySequence int64
}

// AllocationEntry is the place of one instance.
type AllocationEntry struct {
	InstanceUID types.UID
	// Epoch is the instance's spec.epoch.
	Epoch      int64
	Instance   AllocationInstance
	MachineUID types.UID
	// Resources are the cpu and memory that it takes.
	Resources corev1.ResourceList
	// Interfaces are its interfaces. Each takes one slot of its network plugin.
	Interfaces []AllocationInterface
	State      AllocationState
	// InstanceResourceVersion is the version of the instance for which the place was
	// reserved. If the instance changes before it is bound, the place is reserved again.
	InstanceResourceVersion string
	// ReservedBy is the scheduler that made the entry, if it said so. Nothing goes by it.
	ReservedBy *AllocationHolder
	ReservedAt *metav1.Time
	// Adopted: an administrator of the cell added the entry for an instance that already
	// ran.
	Adopted bool
}

// AllocationInstance names an instance.
type AllocationInstance struct {
	Namespace string
	Name      string
}

// AllocationInterface is an interface that takes a slot.
type AllocationInterface struct {
	Name       string
	Attachment string
	Plugin     string
}

// AllocationHolder is one term of a leading scheduler.
type AllocationHolder struct {
	Holder      string
	Transitions int32
}

// HostAllocationStatus follows from the spec, with every write.
type HostAllocationStatus struct {
	// Allocated is the sum of all entries.
	Allocated AllocationResources
	// Available is what is still free. A network plugin that takes any number of
	// interfaces is not listed.
	Available AllocationResources
	// Entries is how many there are.
	Entries    int32
	Conditions []metav1.Condition
}

// AllocationResources is an amount of cpu, memory and interfaces.
type AllocationResources struct {
	CPU    resource.Quantity
	Memory resource.Quantity
	NICs   map[string]int64
}

// vmOperations are the calls that change nothing but what their own VM has: its machine,
// which exists, or a volume or an interface set up for it. The others make a machine
// (CreateMachine, PrepareMigration), or let one go on (Promote).
var vmOperations = []string{"AttachVolume", "AttachInterface", "UpdatePower", "Migrate", "CancelMigration", "Stage", "Attach"}

// HoldsHost says whether op, of which nobody knows what it did, keeps new VMs off the
// host: what it may still bring is not counted in s. An op that can change its own VM
// only holds that VM alone, while s has the VM's entry, and in it the interface that an
// Attach sets up.
func (s *HostAllocationSpec) HoldsHost(op UnresolvedOperation) bool {
	if !slices.Contains(vmOperations, op.Op) || op.MachineUID == "" {
		return true
	}
	return !slices.ContainsFunc(s.Entries, func(e AllocationEntry) bool {
		return e.MachineUID == op.MachineUID && e.Epoch == op.Epoch && (op.Op != "Attach" ||
			slices.ContainsFunc(e.Interfaces, func(i AllocationInterface) bool { return i.Attachment == op.Attachment }))
	})
}
