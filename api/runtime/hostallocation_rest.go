// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package runtime

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	kruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

func (o *HostAllocation) GetObjectMeta() *metav1.ObjectMeta { return &o.ObjectMeta }
func (o *HostAllocation) NamespaceScoped() bool             { return false }
func (o *HostAllocation) New() kruntime.Object              { return &HostAllocation{} }
func (o *HostAllocation) NewList() kruntime.Object          { return &HostAllocationList{} }
func (o *HostAllocation) GetSingularName() string           { return "hostallocation" }
func (o *HostAllocation) GetGroupResource() schema.GroupResource {
	return SchemeGroupVersion.WithResource("hostallocations").GroupResource()
}

// PrepareForCreate derives the status (apiserver-kit's PrepareForCreater):
// whatever a client sent is overwritten.
func (o *HostAllocation) PrepareForCreate(_ context.Context) {
	o.Status = o.Spec.derive(nil)
	delete(o.Annotations, AnnotationQuarantineReleasedUntil)
}

// PrepareForUpdate derives the status anew (apiserver-kit's
// PrepareForUpdater), keeping a condition's transition time while its
// status holds, and records a release of the lost-host quarantine
// (AnnotationQuarantineReleasedUntil): whatever a client sent for it is
// replaced by the stored value, raised to the deadline this write lowers.
// Who may lower it is allocadmission's.
func (o *HostAllocation) PrepareForUpdate(_ context.Context, old kruntime.Object) {
	var conditions []metav1.Condition
	prev, ok := old.(*HostAllocation)
	if ok {
		conditions = prev.Status.Conditions
	}
	o.Status = o.Spec.derive(conditions)
	if !ok {
		return
	}
	released := ReleasedUntil(prev.Annotations)
	if was, cur := prev.Spec.LostQuarantineUntil, o.Spec.LostQuarantineUntil; was != nil && (cur == nil || cur.Before(was)) &&
		(released == nil || released.Before(was)) {
		released = was
	}
	delete(o.Annotations, AnnotationQuarantineReleasedUntil)
	if released != nil {
		if o.Annotations == nil {
			o.Annotations = map[string]string{}
		}
		o.Annotations[AnnotationQuarantineReleasedUntil] = released.UTC().Format(time.RFC3339)
	}
}

// derive is the status of s, its conditions set over prev.
func (s *HostAllocationSpec) derive(prev []metav1.Condition) HostAllocationStatus {
	allocated := s.Allocated()
	st := HostAllocationStatus{Allocated: allocated, Available: s.Available(), Entries: int32(len(s.Entries)),
		Conditions: append([]metav1.Condition(nil), prev...)}
	over := metav1.Condition{Type: ConditionOvercommitted, Status: metav1.ConditionFalse, Reason: ReasonWithinCapacity,
		Message: "the entries and foreign usage fit the capacity"}
	if dims := s.Overcommitted(); len(dims) > 0 {
		over = metav1.Condition{Type: ConditionOvercommitted, Status: metav1.ConditionTrue, Reason: ReasonOvercommitted,
			Message: "over capacity in " + strings.Join(dims, ", ")}
	}
	consistent := metav1.Condition{Type: ConditionAllocationConsistent, Status: metav1.ConditionTrue, Reason: ReasonConsistent,
		Message: "not quarantined"}
	if q := s.Quarantine; q != nil {
		consistent = metav1.Condition{Type: ConditionAllocationConsistent, Status: metav1.ConditionFalse, Reason: string(q.Reason), Message: q.Message}
	}
	st.Conditions = slices.DeleteFunc(st.Conditions, func(c metav1.Condition) bool {
		return c.Type != ConditionOvercommitted && c.Type != ConditionAllocationConsistent
	})
	meta.SetStatusCondition(&st.Conditions, over)
	meta.SetStatusCondition(&st.Conditions, consistent)
	return st
}

// Allocated sums the entries: cpu, memory, and one NIC slot per interface
// on its plugin. Admission computes it from the stored record, never from
// a client's status.
func (s *HostAllocationSpec) Allocated() AllocationResources {
	a := AllocationResources{CPU: resource.MustParse("0"), Memory: resource.MustParse("0")}
	for i := range s.Entries {
		e := &s.Entries[i]
		if q, ok := e.Resources[corev1.ResourceCPU]; ok {
			a.CPU.Add(q)
		}
		if q, ok := e.Resources[corev1.ResourceMemory]; ok {
			a.Memory.Add(q)
		}
		for _, f := range e.Interfaces {
			if a.NICs == nil {
				a.NICs = map[string]int64{}
			}
			a.NICs[f.Plugin]++
		}
	}
	return a
}

// Overcommitted names every dimension in which the record holds more than
// its limit (design §4.2, §4.15): cpu or memory allocated beyond capacity;
// a finite plugin whose foreign usage and allocated slots exceed its slots
// (0 slots are none); a plugin absent from the capacity with any allocated
// or foreign slot on it. An unlimited plugin (UnlimitedNICs) is never over.
// None means within capacity.
func (s *HostAllocationSpec) Overcommitted() []string {
	a := s.Allocated()
	var dims []string
	if a.CPU.Cmp(s.Capacity.CPU) > 0 {
		dims = append(dims, "cpu")
	}
	if a.Memory.Cmp(s.Capacity.Memory) > 0 {
		dims = append(dims, "memory")
	}
	for _, p := range s.plugins(a) {
		used := a.NICs[p] + s.ForeignUsage.NICs[p]
		limit, ok := s.Capacity.NICs[p]
		switch {
		case slices.Contains(s.Capacity.UnlimitedNICs, p):
		case !ok && used > 0:
			dims = append(dims, fmt.Sprintf("nics[%s] (the host has no such plugin)", p))
		case ok && used > limit:
			dims = append(dims, fmt.Sprintf("nics[%s]", p))
		}
	}
	return dims
}

// Available is what the record has room for, never negative: cpu and
// memory beyond the allocated, and for each finite plugin its slots less
// its foreign usage and its allocated slots (a plugin of 0 slots is listed
// with none). An unlimited plugin is not listed (it always has room);
// neither is a plugin the capacity lacks (it has none).
func (s *HostAllocationSpec) Available() AllocationResources {
	a := s.Allocated()
	out := AllocationResources{CPU: s.Capacity.CPU.DeepCopy(), Memory: s.Capacity.Memory.DeepCopy()}
	out.CPU.Sub(a.CPU)
	out.Memory.Sub(a.Memory)
	if out.CPU.Sign() < 0 {
		out.CPU = resource.MustParse("0")
	}
	if out.Memory.Sign() < 0 {
		out.Memory = resource.MustParse("0")
	}
	for p, limit := range s.Capacity.NICs {
		if out.NICs == nil {
			out.NICs = map[string]int64{}
		}
		out.NICs[p] = max(0, limit-s.ForeignUsage.NICs[p]-a.NICs[p])
	}
	return out
}

// plugins are the plugins of the capacity, the allocated slots and the
// foreign usage, sorted.
func (s *HostAllocationSpec) plugins(a AllocationResources) []string {
	var ps []string
	for _, m := range []map[string]int64{s.Capacity.NICs, a.NICs, s.ForeignUsage.NICs} {
		for p := range m {
			if !slices.Contains(ps, p) {
				ps = append(ps, p)
			}
		}
	}
	slices.Sort(ps)
	return ps
}

// EntryKey keys an entry: its instance UID and epoch.
type EntryKey struct {
	InstanceUID string
	Epoch       int64
}

// Key is e's key.
func (e *AllocationEntry) Key() EntryKey {
	return EntryKey{InstanceUID: string(e.InstanceUID), Epoch: e.Epoch}
}
