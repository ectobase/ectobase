// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package v1alpha1

import (
	"encoding/json"
	"fmt"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

// TestHostAllocationSize: a full record (512 entries, one interface each)
// stays within the proposed 256 KiB (cell allocation and fencing design
// §4.11), well under etcd's 1.5 MiB request limit. The size is logged for
// the measurements.
func TestHostAllocationSize(t *testing.T) {
	at := metav1.NewTime(time.Unix(1766138400, 0))
	a := HostAllocation{
		TypeMeta:   metav1.TypeMeta{APIVersion: SchemeGroupVersion.String(), Kind: "HostAllocation"},
		ObjectMeta: metav1.ObjectMeta{Name: "host-1", UID: "5d0e8f3c-0000-4000-8000-000000000001", ResourceVersion: "18790"},
		Spec: HostAllocationSpec{
			HostUID: "5d0e8f3c-0000-4000-8000-000000000002",
			Capacity: AllocationCapacity{CPU: resource.MustParse("512"), Memory: resource.MustParse("2Ti"),
				NICs: map[string]int64{"evpn": 1024}, HostResourceVersion: "18790"},
		},
	}
	for n := range MaxAllocationEntries {
		a.Spec.Entries = append(a.Spec.Entries, AllocationEntry{
			InstanceUID: types.UID(fmt.Sprintf("9b1c0000-0000-4000-8000-%012d", n)), Epoch: 3,
			Instance:   AllocationInstance{Namespace: "tenant-a", Name: fmt.Sprintf("web-%04d.e3", n)},
			MachineUID: types.UID(fmt.Sprintf("77aa0000-0000-4000-8000-%012d", n)),
			Resources:  corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("4Gi")},
			Interfaces: []AllocationInterface{{Name: "eth0", Attachment: fmt.Sprintf("web-%04d.e3.eth0", n), Plugin: "evpn"}},
			State:      AllocationBound, InstanceResourceVersion: "18823",
			ReservedBy: &AllocationHolder{Holder: "ectobase-cell-scheduler-5bc74746bb-k55sk_029a6c1e-0000-4000-8000-000000000000", Transitions: 4},
			ReservedAt: &at,
		})
	}
	raw, err := json.Marshal(a)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("a %d-entry record is %d bytes (%.1f KiB)", MaxAllocationEntries, len(raw), float64(len(raw))/1024)
	if len(raw) > 256<<10 {
		t.Errorf("a full record is %d bytes, over the proposed 256 KiB", len(raw))
	}
}

// TestAllocationFull (B7.4b review, I6): a record with every entry, or
// within one entry of its byte budget, has no room for a placement; the
// worst record admission lets through (its budget, then one entry of the
// most interfaces) stays well under etcd's 1.5 MiB request limit.
func TestAllocationFull(t *testing.T) {
	rec := func(entries, ifaces int) *HostAllocation {
		a := &HostAllocation{ObjectMeta: metav1.ObjectMeta{Name: "host-1"}}
		for n := range entries {
			e := AllocationEntry{InstanceUID: types.UID(fmt.Sprintf("9b1c0000-0000-4000-8000-%012d", n)), Epoch: 3,
				Instance:   AllocationInstance{Namespace: "tenant-a", Name: fmt.Sprintf("web-%04d.e3", n)},
				MachineUID: types.UID(fmt.Sprintf("77aa0000-0000-4000-8000-%012d", n)), State: AllocationBound,
				Resources: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("4Gi")}}
			for i := range ifaces {
				e.Interfaces = append(e.Interfaces, AllocationInterface{Name: fmt.Sprintf("eth%d", i), Attachment: fmt.Sprintf("web-%04d.e3.eth%d", n, i), Plugin: "evpn"})
			}
			a.Spec.Entries = append(a.Spec.Entries, e)
		}
		return a
	}
	if AllocationFull(rec(1, 1)) {
		t.Error("a record of one entry is full")
	}
	if !AllocationFull(rec(MaxAllocationEntries, 0)) {
		t.Error("a record of every entry has room")
	}
	one := rec(1, MaxInstanceInterfaces)
	raw, _ := json.Marshal(one.Spec.Entries[0])
	if len(raw)*2 > MaxEntryBytes {
		t.Errorf("an entry of %d interfaces is %d bytes: more than half the headroom %d (its managedFields are about as large)", MaxInstanceInterfaces, len(raw), MaxEntryBytes)
	}
	big := rec(420, MaxInstanceInterfaces)
	if !AllocationFull(big) {
		t.Errorf("a record of %d bytes has room", len(must(json.Marshal(big))))
	}
	if worst := MaxAllocationBytes + MaxEntryBytes; worst > (3<<20)/4 {
		t.Errorf("the largest record admission writes, %d bytes, is not well under 1.5 MiB", worst)
	}
}

func must[T any](v T, err error) T {
	if err != nil {
		panic(err)
	}
	return v
}
