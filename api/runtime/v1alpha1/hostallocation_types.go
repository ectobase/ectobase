// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package v1alpha1

import (
	"slices"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
)

// MaxAllocationEntries is the most entries that a HostAllocation has: 512.
const MaxAllocationEntries = runtimeapi.MaxAllocationEntries

// Further limits of a HostAllocation: how large a record gets (512 KiB), how large one
// entry may be (8 KiB), and how many interfaces an instance may have (16).
const (
	MaxAllocationBytes    = runtimeapi.MaxAllocationBytes
	MaxEntryBytes         = runtimeapi.MaxEntryBytes
	MaxInstanceInterfaces = runtimeapi.MaxInstanceInterfaces
)

// AllocationFull reports whether rec has no room for another entry, whatever cpu and
// memory are free: it has 512 entries, or is within one entry of its largest size. Nothing
// new is placed on such a host.
func AllocationFull(rec *HostAllocation) bool {
	return len(rec.Spec.Entries) >= MaxAllocationEntries || runtimeapi.AllocationBytes(rec) > MaxAllocationBytes-MaxEntryBytes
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
	ConditionOvercommitted = runtimeapi.ConditionOvercommitted
	// ConditionAllocationConsistent is False while the record is quarantined, with the
	// reason of the quarantine.
	ConditionAllocationConsistent = runtimeapi.ConditionAllocationConsistent
	// ReasonWithinCapacity (Overcommitted False): the entries fit.
	ReasonWithinCapacity = runtimeapi.ReasonWithinCapacity
	// ReasonOvercommitted (Overcommitted True): the entries take more than the host has.
	//
	// On Ready of an instance (False): the host does not start it for that reason.
	ReasonOvercommitted = runtimeapi.ReasonOvercommitted
	// ReasonConsistent (AllocationConsistent True): the record is not quarantined.
	ReasonConsistent = runtimeapi.ReasonConsistent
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
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec HostAllocationSpec `json:"spec"`
	// +optional
	Status HostAllocationStatus `json:"status,omitempty"`
}

// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// HostAllocationList is a list of HostAllocation objects.
type HostAllocationList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`

	Items []HostAllocation `json:"items"`
}

// HostAllocationSpec is what the host has and what is given out.
type HostAllocationSpec struct {
	// HostUID is the UID of the Host. A Host that is created again gets a new record.
	HostUID types.UID `json:"hostUID"`
	// Capacity is what the Host reports to have.
	Capacity AllocationCapacity `json:"capacity"`
	// Quarantine, if set, keeps anything new off the host. It goes once the evidence is
	// there that the record is right.
	// +optional
	Quarantine *AllocationQuarantine `json:"quarantine,omitempty"`
	// RestorePending: the cell's etcd was restored from a backup, and nobody has checked
	// the record against the host yet. Nothing new is placed on the host. Only an
	// administrator of the cell removes it, at the end of the restore.
	// +optional
	RestorePending bool `json:"restorePending,omitempty"`
	// ForeignUsage is what the host has in use without an entry, as its inventory says.
	// +optional
	ForeignUsage ForeignUsage `json:"foreignUsage,omitempty"`
	// Entries are the instances that have a place on the host, 512 at most. An entry is
	// known by the instance's UID and epoch.
	// +optional
	// +listType=atomic
	Entries []AllocationEntry `json:"entries,omitempty"`
}

// AllocationCapacity is what a host has.
type AllocationCapacity struct {
	// CPU that the host offers to VMs.
	CPU resource.Quantity `json:"cpu"`
	// Memory that the host offers to VMs.
	Memory resource.Quantity `json:"memory"`
	// NICs is how many interfaces each network plugin takes. 0 means none.
	// +optional
	NICs map[string]int64 `json:"nics,omitempty"`
	// UnlimitedNICs are the network plugins that take any number. A plugin in neither list
	// takes none.
	// +optional
	// +listType=set
	UnlimitedNICs []string `json:"unlimitedNICs,omitempty"`
	// HostResourceVersion is the version of the Host that this was read from.
	HostResourceVersion string `json:"hostResourceVersion"`
}

// AllocationQuarantine is why a record is quarantined, and since when.
type AllocationQuarantine struct {
	// Reason is the first of the reasons.
	Reason QuarantineReason `json:"reason"`
	// Reasons are all of them. Each stays until there is evidence against it. If the list
	// is empty, reason is the only one.
	// +optional
	// +listType=atomic
	Reasons []QuarantineReason `json:"reasons,omitempty"`
	// Message says more about it.
	// +optional
	Message string `json:"message,omitempty"`
	// Since is when the quarantine began.
	// +optional
	Since metav1.Time `json:"since,omitempty"`
	// InventoryNonce is random, and new with each reason that is added. An inventory ends
	// the quarantine only if it repeats this value, so an older one does not.
	InventoryNonce string `json:"inventoryNonce"`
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

// ForeignUsage is what a host has in use without an entry.
type ForeignUsage struct {
	// NICs counts the interfaces in the host's foreignAttachments by network plugin.
	// +optional
	NICs map[string]int64 `json:"nics,omitempty"`
	// InventorySession is the sessionUID of the inventory that says so.
	// +optional
	InventorySession string `json:"inventorySession,omitempty"`
	// InventorySequence is the sequence of that inventory.
	// +optional
	InventorySequence int64 `json:"inventorySequence,omitempty"`
}

// AllocationEntry is the place of one instance.
type AllocationEntry struct {
	// InstanceUID is the UID of the instance.
	InstanceUID types.UID `json:"instanceUID"`
	// Epoch is the instance's spec.epoch.
	Epoch int64 `json:"epoch"`
	// Instance is the namespace and name of the instance.
	Instance AllocationInstance `json:"instance"`
	// MachineUID is the UID of its Machine.
	MachineUID types.UID `json:"machineUID"`
	// Resources are the cpu and memory that it takes.
	Resources corev1.ResourceList `json:"resources"`
	// Interfaces are its interfaces. Each takes one slot of its network plugin.
	// +optional
	// +listType=map
	// +listMapKey=name
	Interfaces []AllocationInterface `json:"interfaces,omitempty"`
	// State is Reserved or Bound.
	State AllocationState `json:"state"`
	// InstanceResourceVersion is the version of the instance for which the place was
	// reserved. If the instance changes before it is bound, the place is reserved again.
	// +optional
	InstanceResourceVersion string `json:"instanceResourceVersion,omitempty"`
	// ReservedBy is the scheduler that made the entry, if it said so. Nothing goes by it.
	// +optional
	ReservedBy *AllocationHolder `json:"reservedBy,omitempty"`
	// ReservedAt is when the entry was made. Nothing goes by it.
	// +optional
	ReservedAt *metav1.Time `json:"reservedAt,omitempty"`
	// Adopted: an administrator of the cell added the entry for an instance that already
	// ran.
	// +optional
	Adopted bool `json:"adopted,omitempty"`
}

// AllocationInstance names an instance.
type AllocationInstance struct {
	// Namespace of the instance.
	Namespace string `json:"namespace"`
	// Name of the instance.
	Name string `json:"name"`
}

// AllocationInterface is an interface that takes a slot.
type AllocationInterface struct {
	// Name of the interface.
	Name string `json:"name"`
	// Attachment is the name of its NetworkAttachment.
	Attachment string `json:"attachment"`
	// Plugin is the network plugin whose slot it takes.
	Plugin string `json:"plugin"`
}

// AllocationHolder is one term of a leading scheduler.
type AllocationHolder struct {
	// Holder is the identity in its election Lease.
	Holder string `json:"holder"`
	// Transitions is the number of changes of leader in that Lease.
	Transitions int32 `json:"transitions"`
}

// HostAllocationStatus follows from the spec, with every write.
type HostAllocationStatus struct {
	// Allocated is the sum of all entries.
	// +optional
	Allocated AllocationResources `json:"allocated,omitempty"`
	// Available is what is still free. A network plugin that takes any number of
	// interfaces is not listed.
	// +optional
	Available AllocationResources `json:"available,omitempty"`
	// Entries is how many there are.
	// +optional
	Entries int32 `json:"entries,omitempty"`
	// Conditions are Overcommitted and AllocationConsistent.
	// +optional
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// AllocationResources is an amount of cpu, memory and interfaces.
type AllocationResources struct {
	// CPU in cores.
	// +optional
	CPU resource.Quantity `json:"cpu,omitempty"`
	// Memory in bytes.
	// +optional
	Memory resource.Quantity `json:"memory,omitempty"`
	// NICs is the number of interfaces for each network plugin.
	// +optional
	NICs map[string]int64 `json:"nics,omitempty"`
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
