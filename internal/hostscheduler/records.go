// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package hostscheduler

import (
	"fmt"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

// FromRecords returns the hosts among hosts that have room in their
// allocation record (cell allocation and fencing design §4.4 step 1), each
// with the record's capacity and allocation as its capacity and usage, and
// a misfit for each other: no record, a record of another incarnation
// (retired), quarantined, behind the restore barrier, Overcommitted, or
// full (the entry limit, or its size budget; AllocationFull). The records
// only propose: each placement reads its host's record again, uncached,
// and the cell admits the reservation against the record as stored.
func FromRecords(hosts []HostInfo, records map[string]*runtimev1alpha1.HostAllocation, own ...types.UID) ([]HostInfo, []HostMisfit) {
	var out []HostInfo
	var misfits []HostMisfit
	for _, h := range hosts {
		if why := unplaceable(h.UID, records[h.Name]); why != "" {
			misfits = append(misfits, HostMisfit{Host: h.Name, Reason: why})
			continue
		}
		out = append(out, withRecord(h, records[h.Name], own...))
	}
	return out, misfits
}

// withRecord is h with the capacity and the usage of its record rec, own's room aside:
// what it holds itself, or what is held for it.
func withRecord(h HostInfo, rec *runtimev1alpha1.HostAllocation, own ...types.UID) HostInfo {
	h.Capacity = corev1.ResourceList{corev1.ResourceCPU: rec.Spec.Capacity.CPU, corev1.ResourceMemory: rec.Spec.Capacity.Memory}
	h.Used = corev1.ResourceList{}
	for _, e := range rec.Spec.Entries {
		if !slices.Contains(own, e.InstanceUID) {
			AddUsage(map[string]corev1.ResourceList{h.Name: h.Used}, h.Name, e.Resources)
		}
	}
	return h
}

// unplaceable says why rec, host incarnation uid's record, admits no
// placement, or "".
func unplaceable(uid types.UID, rec *runtimev1alpha1.HostAllocation) string {
	switch {
	case rec == nil:
		return "it has no allocation record yet"
	case rec.Spec.HostUID != uid:
		return fmt.Sprintf("its allocation record is of an earlier incarnation (%s), retiring", rec.Spec.HostUID)
	case rec.Spec.Quarantine != nil:
		return fmt.Sprintf("its allocation record is quarantined (%s)", rec.Spec.Quarantine.Reason)
	case rec.Spec.RestorePending:
		return "its allocation record waits for the restore barrier to be lowered"
	case len(overcommitted(rec)) > 0:
		return "its allocation record is Overcommitted in " + strings.Join(overcommitted(rec), ", ")
	case runtimev1alpha1.AllocationFull(rec):
		return "its allocation record is full (entry limit or size budget)"
	}
	return ""
}

// RecordSiblings returns the hosts whose records hold an entry of Machine
// machine of another instance than own: two copies of one Machine never
// share a host (design §4.1), which the record enforces.
func RecordSiblings(records map[string]*runtimev1alpha1.HostAllocation, machine string, own ...types.UID) sets.Set[string] {
	hosts := sets.New[string]()
	if machine == "" {
		return hosts
	}
	for name, rec := range records {
		for _, e := range rec.Spec.Entries {
			if string(e.MachineUID) == machine && !slices.Contains(own, e.InstanceUID) {
				hosts.Insert(name)
			}
		}
	}
	return hosts
}

// overcommitted names the dimensions in which rec holds more than its
// limit, as the cell derives it (runtimeapi.HostAllocationSpec.Overcommitted).
func overcommitted(rec *runtimev1alpha1.HostAllocation) []string {
	spec := runtimeapi.HostAllocationSpec{}
	if err := runtimev1alpha1.Convert_v1alpha1_HostAllocationSpec_To_runtime_HostAllocationSpec(&rec.Spec, &spec, nil); err != nil {
		return []string{"its spec (" + err.Error() + ")"}
	}
	return spec.Overcommitted()
}

// reservedOn names the host whose record holds a Reserved entry of inst
// (its UID and epoch), or "".
func reservedOn(records map[string]*runtimev1alpha1.HostAllocation, inst *runtimev1alpha1.MachineInstance) string {
	for name, rec := range records {
		for _, e := range rec.Spec.Entries {
			if e.InstanceUID == inst.UID && e.Epoch == inst.Spec.Epoch && e.State == runtimev1alpha1.AllocationReserved {
				return name
			}
		}
	}
	return ""
}
