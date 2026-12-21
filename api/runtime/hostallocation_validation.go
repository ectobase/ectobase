// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package runtime

import (
	"context"
	"slices"
	"strconv"

	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/resource"
	apimachineryvalidation "k8s.io/apimachinery/pkg/api/validation"
	kruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/validation/field"
)

// ValidateName implements apiserver-kit's NameValidator: a record is named
// after its Host, a DNS-1123 label.
func (o *HostAllocation) ValidateName(name string, prefix bool) []string {
	if prefix {
		return apimachineryvalidation.NameIsDNSLabel(name, true)
	}
	return ValidateHostName(name)
}

// Validate implements apiserver-kit's Validater (create): the same-object
// rules of the cell allocation and fencing design §4.2, for every writer
// and with no reads. The cross-key rules are the cell's allocadmission's.
func (o *HostAllocation) Validate(_ context.Context) field.ErrorList {
	return validateHostAllocation(o)
}

// ValidateUpdate implements apiserver-kit's ValidateUpdater: the create
// rules, and what may change of the stored record. Who may make a change
// (an admin's lowering of lostQuarantineUntil, of restorePending) is the
// cell's allocadmission's.
func (o *HostAllocation) ValidateUpdate(_ context.Context, old kruntime.Object) field.ErrorList {
	errs := validateHostAllocation(o)
	prev, ok := old.(*HostAllocation)
	if !ok {
		return errs
	}
	spec := field.NewPath("spec")
	errs = append(errs, apimachineryvalidation.ValidateImmutableField(o.Spec.HostUID, prev.Spec.HostUID, spec.Child("hostUID"))...)
	if cur, was := parseRV(o.Spec.Capacity.HostResourceVersion), parseRV(prev.Spec.Capacity.HostResourceVersion); cur >= 0 && was >= 0 && cur < was {
		errs = append(errs, field.Forbidden(spec.Child("capacity", "hostResourceVersion"),
			"never decreases: a capacity read from an older Host revision never replaces a newer one"))
	}
	if was := prev.Spec.LostQuarantineUntil; was != nil {
		cur := o.Spec.LostQuarantineUntil
		if (cur == nil || cur.Before(was)) && o.Annotations[AnnotationQuarantineReleaseReason] == "" {
			errs = append(errs, field.Forbidden(spec.Child("lostQuarantineUntil"),
				"is never lowered or cleared, but by a cell admin's release, which names its reason in the "+
					AnnotationQuarantineReleaseReason+" annotation"))
		}
	}
	if fu, was := o.Spec.ForeignUsage, prev.Spec.ForeignUsage; fu.InventorySession == was.InventorySession && fu.InventorySequence < was.InventorySequence {
		errs = append(errs, field.Forbidden(spec.Child("foreignUsage", "inventorySequence"),
			"never decreases within an inventory session: an older report never replaces a newer one"))
	}
	stored := make(map[EntryKey]*AllocationEntry, len(prev.Spec.Entries))
	for i := range prev.Spec.Entries {
		stored[prev.Spec.Entries[i].Key()] = &prev.Spec.Entries[i]
	}
	for i := range o.Spec.Entries {
		if was, ok := stored[o.Spec.Entries[i].Key()]; ok {
			errs = append(errs, validateEntryUpdate(&o.Spec.Entries[i], was, spec.Child("entries").Index(i))...)
		}
	}
	return errs
}

// validateEntryUpdate: an entry's identity and demand never change (a
// resize, or any changed demand, is a release and a fresh reservation);
// its state moves only from Reserved to Bound; its instanceResourceVersion
// changes only while it stays Reserved, with the rest unchanged (a
// re-reserve); its interfaces change only while Bound (the NIC deltas,
// which admission decides).
func validateEntryUpdate(cur, was *AllocationEntry, p *field.Path) field.ErrorList {
	var errs field.ErrorList
	immutable := func(name string, a, b any) {
		if !apiequality.Semantic.DeepEqual(a, b) {
			errs = append(errs, field.Forbidden(p.Child(name), "never changes: a changed demand is a release and a fresh reservation"))
		}
	}
	immutable("instance", cur.Instance, was.Instance)
	immutable("machineUID", cur.MachineUID, was.MachineUID)
	immutable("resources", cur.Resources, was.Resources)
	immutable("adopted", cur.Adopted, was.Adopted)
	if was.State == AllocationBound && cur.State != AllocationBound {
		errs = append(errs, field.Forbidden(p.Child("state"), "moves only from Reserved to Bound"))
	}
	if cur.InstanceResourceVersion != was.InstanceResourceVersion && (was.State != AllocationReserved || cur.State != AllocationReserved) {
		errs = append(errs, field.Forbidden(p.Child("instanceResourceVersion"), "changes only while the entry is Reserved (a re-reserve)"))
	}
	if was.State == AllocationReserved && !apiequality.Semantic.DeepEqual(cur.Interfaces, was.Interfaces) {
		errs = append(errs, field.Forbidden(p.Child("interfaces"),
			"never changes while Reserved: a changed demand is a release and a fresh reservation"))
	}
	return errs
}

func validateHostAllocation(o *HostAllocation) field.ErrorList {
	var errs field.ErrorList
	for _, msg := range ValidateHostName(o.Name) {
		errs = append(errs, field.Invalid(field.NewPath("metadata", "name"), o.Name, msg))
	}
	if len(o.Finalizers) > 0 {
		// Nothing holds a record's deletion (review minor 5): a record is
		// deleted only once it is empty, and a record being deleted would
		// otherwise linger, taking new entries.
		errs = append(errs, field.Forbidden(field.NewPath("metadata", "finalizers"), "a HostAllocation carries no finalizers"))
	}
	spec := field.NewPath("spec")
	if o.Spec.HostUID == "" {
		errs = append(errs, field.Required(spec.Child("hostUID"), "a record allocates one Host incarnation"))
	}
	capacity := spec.Child("capacity")
	errs = append(errs, positive(o.Spec.Capacity.CPU, capacity.Child("cpu"))...)
	errs = append(errs, positive(o.Spec.Capacity.Memory, capacity.Child("memory"))...)
	errs = append(errs, nonNegativeSlots(o.Spec.Capacity.NICs, capacity.Child("nics"))...)
	for i, p := range o.Spec.Capacity.UnlimitedNICs {
		path := capacity.Child("unlimitedNICs").Index(i)
		switch _, finite := o.Spec.Capacity.NICs[p]; {
		case p == "":
			errs = append(errs, field.Required(path, "a plugin name"))
		case slices.Contains(o.Spec.Capacity.UnlimitedNICs[:i], p):
			errs = append(errs, field.Duplicate(path, p))
		case finite:
			errs = append(errs, field.Invalid(path, p, "a plugin is unlimited or has slots (nics), not both"))
		}
	}
	if rv := o.Spec.Capacity.HostResourceVersion; rv == "" {
		errs = append(errs, field.Required(capacity.Child("hostResourceVersion"), "the Host revision the capacity was read from"))
	} else if parseRV(rv) < 0 {
		errs = append(errs, field.Invalid(capacity.Child("hostResourceVersion"), rv, "must be a resourceVersion (an unsigned integer)"))
	}
	if q := o.Spec.Quarantine; q != nil {
		if !slices.Contains(QuarantineReasons, q.Reason) {
			errs = append(errs, field.NotSupported(spec.Child("quarantine", "reason"), q.Reason, QuarantineReasons))
		}
		reasons := spec.Child("quarantine", "reasons")
		for i, r := range q.Reasons {
			switch {
			case !slices.Contains(QuarantineReasons, r):
				errs = append(errs, field.NotSupported(reasons.Index(i), r, QuarantineReasons))
			case slices.Contains(q.Reasons[:i], r):
				errs = append(errs, field.Duplicate(reasons.Index(i), r))
			}
		}
		if len(q.Reasons) > 0 && q.Reasons[0] != q.Reason {
			errs = append(errs, field.Invalid(reasons, q.Reasons, "reasons start with the reason"))
		}
		if q.InventoryNonce == "" {
			errs = append(errs, field.Required(spec.Child("quarantine", "inventoryNonce"), "a quarantine carries the nonce a clearing inventory echoes"))
		}
	}
	foreign := spec.Child("foreignUsage")
	errs = append(errs, nonNegativeSlots(o.Spec.ForeignUsage.NICs, foreign.Child("nics"))...)
	if o.Spec.ForeignUsage.InventorySequence < 0 {
		errs = append(errs, field.Invalid(foreign.Child("inventorySequence"), o.Spec.ForeignUsage.InventorySequence, "must not be negative"))
	}
	if len(o.Spec.ForeignUsage.NICs) > 0 && o.Spec.ForeignUsage.InventorySession == "" {
		errs = append(errs, field.Required(foreign.Child("inventorySession"), "foreign usage names the inventory report it was copied from"))
	}
	entries := spec.Child("entries")
	if n := len(o.Spec.Entries); n > MaxAllocationEntries {
		errs = append(errs, field.TooMany(entries, n, MaxAllocationEntries))
	}
	seen := map[EntryKey]bool{}
	for i := range o.Spec.Entries {
		e, p := &o.Spec.Entries[i], entries.Index(i)
		if seen[e.Key()] {
			errs = append(errs, field.Duplicate(p, e.Key()))
		}
		seen[e.Key()] = true
		errs = append(errs, validateEntry(e, p)...)
	}
	return errs
}

func validateEntry(e *AllocationEntry, p *field.Path) field.ErrorList {
	var errs field.ErrorList
	if e.InstanceUID == "" {
		errs = append(errs, field.Required(p.Child("instanceUID"), ""))
	}
	if e.MachineUID == "" {
		errs = append(errs, field.Required(p.Child("machineUID"), "sibling exclusion keys on it"))
	}
	if e.Instance.Namespace == "" || e.Instance.Name == "" {
		errs = append(errs, field.Required(p.Child("instance"), "the instance copy's namespace and name"))
	}
	if len(e.Resources) != 2 {
		errs = append(errs, field.Invalid(p.Child("resources"), e.Resources, "holds exactly cpu and memory"))
	}
	for _, r := range []corev1.ResourceName{corev1.ResourceCPU, corev1.ResourceMemory} {
		if q, ok := e.Resources[r]; !ok || q.Sign() <= 0 {
			errs = append(errs, field.Invalid(p.Child("resources").Key(string(r)), q.String(), "must be present and positive"))
		}
	}
	if n := len(e.Interfaces); n > MaxInstanceInterfaces {
		errs = append(errs, field.TooMany(p.Child("interfaces"), n, MaxInstanceInterfaces))
	}
	names := map[string]bool{}
	for j, f := range e.Interfaces {
		fp := p.Child("interfaces").Index(j)
		if f.Name == "" {
			errs = append(errs, field.Required(fp.Child("name"), ""))
		}
		if names[f.Name] {
			errs = append(errs, field.Duplicate(fp.Child("name"), f.Name))
		}
		names[f.Name] = true
		if f.Plugin == "" {
			errs = append(errs, field.Required(fp.Child("plugin"), "a NIC slot is a plugin's"))
		}
	}
	switch e.State {
	case AllocationReserved:
		if e.InstanceResourceVersion == "" {
			errs = append(errs, field.Required(p.Child("instanceResourceVersion"), "a reservation links to the instance as read"))
		}
	case AllocationBound:
	default:
		errs = append(errs, field.NotSupported(p.Child("state"), e.State, []AllocationState{AllocationReserved, AllocationBound}))
	}
	return errs
}

// positive: q is set and greater than zero.
func positive(q resource.Quantity, p *field.Path) field.ErrorList {
	if q.Sign() <= 0 {
		return field.ErrorList{field.Invalid(p, q.String(), "must be present and positive")}
	}
	return nil
}

// nonNegativeSlots: every plugin's slot count is at least 0.
func nonNegativeSlots(nics map[string]int64, p *field.Path) field.ErrorList {
	var errs field.ErrorList
	for plugin, n := range nics {
		if n < 0 {
			errs = append(errs, field.Invalid(p.Key(plugin), n, "must not be negative"))
		}
	}
	return errs
}

// parseRV is a resourceVersion as an unsigned integer (cell allocation and
// fencing design §10 A2), -1 if it is none.
func parseRV(rv string) int64 {
	n, err := strconv.ParseUint(rv, 10, 63)
	if err != nil {
		return -1
	}
	return int64(n)
}
