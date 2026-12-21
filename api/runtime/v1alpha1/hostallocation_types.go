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

// MaxAllocationEntries is the most entries a HostAllocation holds.
const MaxAllocationEntries = runtimeapi.MaxAllocationEntries

// MaxAllocationBytes, MaxEntryBytes and MaxInstanceInterfaces are the
// record's byte budget, one entry's bound and the interfaces of an
// instance (runtimeapi).
const (
	MaxAllocationBytes    = runtimeapi.MaxAllocationBytes
	MaxEntryBytes         = runtimeapi.MaxEntryBytes
	MaxInstanceInterfaces = runtimeapi.MaxInstanceInterfaces
)

// AllocationFull reports whether rec has no room for another entry
// whatever its capacity: MaxAllocationEntries entries, or a size within
// one entry of its byte budget (B7.4b review, I6). Such a host is offered
// for no placement and reports nothing allocatable.
func AllocationFull(rec *HostAllocation) bool {
	return len(rec.Spec.Entries) >= MaxAllocationEntries || runtimeapi.AllocationBytes(rec) > MaxAllocationBytes-MaxEntryBytes
}

// AnnotationQuarantineReleaseReason, on a HostAllocation, is why a cell
// admin lowered its spec.lostQuarantineUntil.
const AnnotationQuarantineReleaseReason = runtimeapi.AnnotationQuarantineReleaseReason

// AnnotationQuarantineReleasedUntil, on a HostAllocation, is the latest
// spec.lostQuarantineUntil a cell admin's release lowered; the server's.
const AnnotationQuarantineReleasedUntil = runtimeapi.AnnotationQuarantineReleasedUntil

// ReleasedUntil is the deadline a cell admin's release lowered, if any.
func ReleasedUntil(rec *HostAllocation) *metav1.Time {
	return runtimeapi.ReleasedUntil(rec.Annotations)
}

// QuarantineReason is why a HostAllocation is quarantined.
type QuarantineReason string

const (
	QuarantineInventoryPending     QuarantineReason = "InventoryPending"
	QuarantineForeignMachines      QuarantineReason = "ForeignMachines"
	QuarantineUnresolvedOperations QuarantineReason = "UnresolvedOperations"
	QuarantineJournalMissing       QuarantineReason = "JournalMissing"
	QuarantineMissingRecord        QuarantineReason = "MissingRecord"
	QuarantineMissingReservation   QuarantineReason = "MissingReservation"
	QuarantineEntryMismatch        QuarantineReason = "EntryMismatch"
)

// AllocationState is an entry's state.
type AllocationState string

const (
	AllocationReserved AllocationState = "Reserved"
	AllocationBound    AllocationState = "Bound"
)

// The conditions of a HostAllocation's derived status, and their reasons.
const (
	ConditionOvercommitted        = runtimeapi.ConditionOvercommitted
	ConditionAllocationConsistent = runtimeapi.ConditionAllocationConsistent
	ReasonWithinCapacity          = runtimeapi.ReasonWithinCapacity
	ReasonOvercommitted           = runtimeapi.ReasonOvercommitted
	ReasonConsistent              = runtimeapi.ReasonConsistent
)

// +genclient
// +genclient:nonNamespaced
// +genclient:noStatus
// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// HostAllocation is the allocation record of one Host incarnation (cell
// allocation and fencing design §4.2), named after the Host: its effective
// capacity, its quarantine, and one entry per instance copy holding
// capacity on the host. Only a cell serves it. Its status is derived by
// the server on every write; it has no status subresource.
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

// HostAllocationSpec is a record's allocation.
type HostAllocationSpec struct {
	// HostUID is the Host incarnation the record allocates; immutable.
	HostUID types.UID `json:"hostUID"`
	// Capacity is the effective capacity: the Host's reported values at a
	// Host revision.
	Capacity AllocationCapacity `json:"capacity"`
	// Quarantine, when set, keeps the record from admitting reservations,
	// NIC grows and binds.
	// +optional
	Quarantine *AllocationQuarantine `json:"quarantine,omitempty"`
	// LostQuarantineUntil is the lost-host quarantine of the name, carried
	// across incarnations; never lowered but by a cell admin's release.
	// +optional
	LostQuarantineUntil *metav1.Time `json:"lostQuarantineUntil,omitempty"`
	// RestorePending is the restore barrier, independent of the
	// quarantine: set by the restore procedure, cleared only by a cell
	// admin.
	// +optional
	RestorePending bool `json:"restorePending,omitempty"`
	// ForeignUsage is what the record did not allocate but the host holds,
	// as its inventory reports it; written together with Capacity.
	// +optional
	ForeignUsage ForeignUsage `json:"foreignUsage,omitempty"`
	// Entries are the instance copies holding capacity; at most
	// MaxAllocationEntries, keyed by instance UID and epoch (validation
	// refuses a duplicate key). The list is atomic: every writer replaces
	// it whole, by an update conditional on the record's revision, and
	// none applies it, so managedFields name the list, not each entry's
	// fields, which made up about half of a full record (B7.4b.13).
	// +optional
	// +listType=atomic
	Entries []AllocationEntry `json:"entries,omitempty"`
}

// AllocationCapacity is a record's effective capacity.
type AllocationCapacity struct {
	CPU    resource.Quantity `json:"cpu"`
	Memory resource.Quantity `json:"memory"`
	// NICs are the slots per finite network plugin, as reported: 0 is none.
	// +optional
	NICs map[string]int64 `json:"nics,omitempty"`
	// UnlimitedNICs are the plugins the Host reports unlimited: they always
	// have room. A plugin in neither list has no slots.
	// +optional
	// +listType=set
	UnlimitedNICs []string `json:"unlimitedNICs,omitempty"`
	// HostResourceVersion is the Host revision the values were read from;
	// it never decreases.
	HostResourceVersion string `json:"hostResourceVersion"`
}

// AllocationQuarantine is why and since when a record is quarantined.
type AllocationQuarantine struct {
	Reason QuarantineReason `json:"reason"`
	// Reasons are every reason the record is quarantined for, reason
	// first: each is independent, and holds until its own evidence removes
	// it, or the whole quarantine clears. Empty is reason alone.
	// +optional
	// +listType=atomic
	Reasons []QuarantineReason `json:"reasons,omitempty"`
	// +optional
	Message string `json:"message,omitempty"`
	// +optional
	Since metav1.Time `json:"since,omitempty"`
	// InventoryNonce is new whenever the quarantine is set, and whenever a
	// reason is added: a clearing inventory echoes it.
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

// ForeignUsage is usage the record did not allocate.
type ForeignUsage struct {
	// NICs are the slots per plugin held by leftover attachments of no
	// explained copy.
	// +optional
	NICs map[string]int64 `json:"nics,omitempty"`
	// InventorySession and InventorySequence name the inventory report the
	// usage was copied from.
	// +optional
	InventorySession string `json:"inventorySession,omitempty"`
	// +optional
	InventorySequence int64 `json:"inventorySequence,omitempty"`
}

// AllocationEntry is one instance copy's hold.
type AllocationEntry struct {
	InstanceUID types.UID `json:"instanceUID"`
	// Epoch is the copy's spec.epoch.
	Epoch      int64              `json:"epoch"`
	Instance   AllocationInstance `json:"instance"`
	MachineUID types.UID          `json:"machineUID"`
	// Resources are the copy's cpu and memory.
	Resources corev1.ResourceList `json:"resources"`
	// Interfaces hold one NIC slot each.
	// +optional
	// +listType=map
	// +listMapKey=name
	Interfaces []AllocationInterface `json:"interfaces,omitempty"`
	State      AllocationState       `json:"state"`
	// InstanceResourceVersion is the copy as read when reserved: a bind is
	// admitted only at it.
	// +optional
	InstanceResourceVersion string `json:"instanceResourceVersion,omitempty"`
	// ReservedBy and ReservedAt are for audit only.
	// +optional
	ReservedBy *AllocationHolder `json:"reservedBy,omitempty"`
	// +optional
	ReservedAt *metav1.Time `json:"reservedAt,omitempty"`
	// Adopted marks an entry a cell admin adopted in a repair.
	// +optional
	Adopted bool `json:"adopted,omitempty"`
}

// AllocationInstance names an entry's instance copy.
type AllocationInstance struct {
	Namespace string `json:"namespace"`
	Name      string `json:"name"`
}

// AllocationInterface is an entry's NIC slot.
type AllocationInterface struct {
	Name       string `json:"name"`
	Attachment string `json:"attachment"`
	Plugin     string `json:"plugin"`
}

// AllocationHolder is the scheduler tenure that reserved an entry.
type AllocationHolder struct {
	Holder      string `json:"holder"`
	Transitions int32  `json:"transitions"`
}

// HostAllocationStatus is derived from the spec on every write.
type HostAllocationStatus struct {
	// Allocated sums the entries.
	// +optional
	Allocated AllocationResources `json:"allocated,omitempty"`
	// Available is what the record has room for: cpu and memory beyond
	// Allocated, and the free slots of each finite plugin (an unlimited one
	// is not listed). Never negative.
	// +optional
	Available AllocationResources `json:"available,omitempty"`
	// Entries counts them.
	// +optional
	Entries int32 `json:"entries,omitempty"`
	// +optional
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// AllocationResources are cpu, memory and NIC slots per plugin.
type AllocationResources struct {
	// +optional
	CPU resource.Quantity `json:"cpu,omitempty"`
	// +optional
	Memory resource.Quantity `json:"memory,omitempty"`
	// +optional
	NICs map[string]int64 `json:"nics,omitempty"`
}
