// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package runtime

import (
	"encoding/json"
	"math"
	"slices"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

// MaxAllocationEntries is the most entries a HostAllocation holds: a record
// that has them has no room, whatever its CPU and memory (cell allocation
// and fencing design §4.1, §4.11).
const MaxAllocationEntries = 512

// MaxAllocationBytes is the byte budget of a HostAllocation (B7.4b review,
// I6): a record whose serialized size, its managedFields included,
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
// the most NIC slots one allocation entry holds (B7.4b review, I6).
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

// AnnotationQuarantineReleaseReason, on a HostAllocation, is why a cell
// admin lowered its spec.lostQuarantineUntil: the only write that may lower
// it carries it, and the record keeps it for audit (design §4.21).
const AnnotationQuarantineReleaseReason = "runtime.ectobase.dev/quarantine-release-reason"

// AnnotationQuarantineReleasedUntil, on a HostAllocation, is the latest
// spec.lostQuarantineUntil a cell admin's release lowered (RFC 3339). The
// server writes it, never a client: a write that lowers the quarantine
// records the deadline it lowered, and every other write keeps the stored
// value. The scheduler raises the quarantine again only from a deadline
// later than it (a new loss), so an admin's release stays released.
const AnnotationQuarantineReleasedUntil = "runtime.ectobase.dev/quarantine-released-until"

// ReleasedUntil is the deadline a cell admin's release lowered, from a
// record's annotations (AnnotationQuarantineReleasedUntil), if any.
func ReleasedUntil(annotations map[string]string) *metav1.Time {
	t, err := time.Parse(time.RFC3339, annotations[AnnotationQuarantineReleasedUntil])
	if err != nil {
		return nil
	}
	return &metav1.Time{Time: t}
}

// QuarantineReason is why a HostAllocation is quarantined (design §4.17).
type QuarantineReason string

const (
	// QuarantineInventoryPending: every new record; it waits for a
	// complete, quiesced runtime inventory of its incarnation.
	QuarantineInventoryPending QuarantineReason = "InventoryPending"
	// QuarantineForeignMachines: the inventory reports a machine no entry
	// of this incarnation explains.
	QuarantineForeignMachines QuarantineReason = "ForeignMachines"
	// QuarantineUnresolvedOperations: the inventory reports a runtime
	// operation of uncertain outcome.
	QuarantineUnresolvedOperations QuarantineReason = "UnresolvedOperations"
	// QuarantineJournalMissing: the inventory reports the host's operation
	// journal missing or not verified (InventoryComplete=False with a
	// journal reason): what it would hold uncertain is unknown.
	QuarantineJournalMissing QuarantineReason = "JournalMissing"
	// QuarantineMissingRecord: no record existed while an instance was bound
	// to the incarnation; the record was created to carry this.
	QuarantineMissingRecord QuarantineReason = "MissingRecord"
	// QuarantineMissingReservation: an instance bound to the incarnation has
	// no entry.
	QuarantineMissingReservation QuarantineReason = "MissingReservation"
	// QuarantineEntryMismatch: an entry differs from its bound instance.
	QuarantineEntryMismatch QuarantineReason = "EntryMismatch"
)

// QuarantineReasons are the reasons a record is quarantined for.
var QuarantineReasons = []QuarantineReason{QuarantineInventoryPending, QuarantineForeignMachines, QuarantineUnresolvedOperations,
	QuarantineJournalMissing, QuarantineMissingRecord, QuarantineMissingReservation, QuarantineEntryMismatch}

// InventoryQuarantine reports whether reason is an inventory quarantine
// (no gated operation runs), not an allocation one (design §4.8).
func InventoryQuarantine(reason QuarantineReason) bool {
	switch reason {
	case QuarantineInventoryPending, QuarantineForeignMachines, QuarantineUnresolvedOperations, QuarantineJournalMissing:
		return true
	}
	return false
}

// AllocationState is an entry's state.
type AllocationState string

const (
	// AllocationReserved: reserved; its instance is not bound yet.
	AllocationReserved AllocationState = "Reserved"
	// AllocationBound: its instance is bound to the record's incarnation.
	AllocationBound AllocationState = "Bound"
)

// The conditions of a HostAllocation's derived status, and their reasons.
const (
	// ConditionOvercommitted is True iff the record holds more than its
	// limit in any dimension.
	ConditionOvercommitted = "Overcommitted"
	// ConditionAllocationConsistent is False, with the quarantine's reason,
	// iff the record is quarantined.
	ConditionAllocationConsistent = "AllocationConsistent"

	ReasonWithinCapacity = "WithinCapacity"
	ReasonOvercommitted  = "Overcommitted"
	ReasonConsistent     = "Consistent"
)

// +genclient
// +genclient:nonNamespaced
// +genclient:noStatus
// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// HostAllocation is the allocation record of one Host incarnation (cell
// allocation and fencing design §4.2): named after the Host, it holds the
// effective capacity, the quarantine, and one entry per instance copy that
// holds capacity on the host. Capacity, reservations and quarantine are
// one object, so every decision admission checks against them is atomic
// with the commit. Only a cell serves it. It has no status subresource: the
// registry strategy derives status on every write.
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

// HostAllocationSpec is a record's allocation.
type HostAllocationSpec struct {
	// HostUID is the Host incarnation the record allocates; immutable.
	HostUID types.UID
	// Capacity is the effective capacity: the Host's reported values at a
	// Host revision.
	Capacity AllocationCapacity
	// Quarantine, when set, keeps the record from admitting reservations,
	// NIC grows and binds.
	Quarantine *AllocationQuarantine
	// LostQuarantineUntil is the lost-host quarantine of the name, carried
	// across incarnations; never lowered but by a cell admin's release.
	LostQuarantineUntil *metav1.Time
	// RestorePending is the restore barrier, independent of the quarantine:
	// set by the restore procedure, cleared only by a cell admin.
	RestorePending bool
	// ForeignUsage is what the record did not allocate but the host holds,
	// as its inventory reports it; written together with Capacity.
	ForeignUsage ForeignUsage
	// Entries are the instance copies holding capacity; at most
	// MaxAllocationEntries, keyed by instance UID and epoch.
	Entries []AllocationEntry
}

// AllocationCapacity is a record's effective capacity.
type AllocationCapacity struct {
	CPU    resource.Quantity
	Memory resource.Quantity
	// NICs are the slots per finite network plugin, as reported: 0 is none.
	NICs map[string]int64
	// UnlimitedNICs are the plugins the Host reports unlimited (B7.4b
	// review, I5): they always have room. A plugin in neither list has no
	// slots.
	UnlimitedNICs []string
	// HostResourceVersion is the Host revision the values were read from;
	// it never decreases.
	HostResourceVersion string
}

// AllocationQuarantine is why and since when a record is quarantined.
type AllocationQuarantine struct {
	Reason QuarantineReason
	// Reasons are every reason the record is quarantined for, Reason first
	// (design §4.17): each is independent, and holds until its own evidence
	// removes it, or the whole quarantine clears. Empty is Reason alone.
	Reasons []QuarantineReason
	Message string
	Since   metav1.Time
	// InventoryNonce is new whenever the quarantine is set, and whenever a
	// reason is added: a clearing inventory echoes it.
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
// operation runs (design §4.8), but the exact repeat of an unresolved
// operation under UnresolvedOperations alone.
func (q *AllocationQuarantine) InventoryQuarantined() bool {
	return slices.ContainsFunc(q.All(), InventoryQuarantine)
}

// ForeignUsage is usage the record did not allocate.
type ForeignUsage struct {
	// NICs are the slots per plugin held by leftover attachments of no
	// explained copy.
	NICs map[string]int64
	// InventorySession and InventorySequence name the inventory report the
	// usage was copied from.
	InventorySession  string
	InventorySequence int64
}

// AllocationEntry is one instance copy's hold.
type AllocationEntry struct {
	InstanceUID types.UID
	// Epoch is the copy's spec.epoch.
	Epoch      int64
	Instance   AllocationInstance
	MachineUID types.UID
	// Resources are the copy's cpu and memory.
	Resources corev1.ResourceList
	// Interfaces hold one NIC slot each.
	Interfaces []AllocationInterface
	State      AllocationState
	// InstanceResourceVersion is the copy as read when reserved: a bind is
	// admitted only at it.
	InstanceResourceVersion string
	// ReservedBy and ReservedAt are for audit only.
	ReservedBy *AllocationHolder
	ReservedAt *metav1.Time
	// Adopted marks an entry a cell admin adopted in a repair.
	Adopted bool
}

// AllocationInstance names an entry's instance copy.
type AllocationInstance struct {
	Namespace string
	Name      string
}

// AllocationInterface is an entry's NIC slot.
type AllocationInterface struct {
	Name       string
	Attachment string
	Plugin     string
}

// AllocationHolder is the scheduler tenure that reserved an entry.
type AllocationHolder struct {
	Holder      string
	Transitions int32
}

// HostAllocationStatus is derived from the spec on every write.
type HostAllocationStatus struct {
	// Allocated sums the entries.
	Allocated AllocationResources
	// Available is what the record has room for: cpu and memory beyond
	// Allocated, and the free slots of each finite plugin (an unlimited one
	// is not listed). Never negative.
	Available AllocationResources
	// Entries counts them.
	Entries    int32
	Conditions []metav1.Condition
}

// AllocationResources are cpu, memory and NIC slots per plugin.
type AllocationResources struct {
	CPU    resource.Quantity
	Memory resource.Quantity
	NICs   map[string]int64
}
