// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package runtime

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

// allocResources is an entry's demand.
func allocResources(cpu, memory string) corev1.ResourceList {
	return corev1.ResourceList{corev1.ResourceCPU: resource.MustParse(cpu), corev1.ResourceMemory: resource.MustParse(memory)}
}

// entry is a Reserved entry of instance web.e<n> (UID i<n>, Machine m<n>).
func entry(n int, cpu, memory string, ifaces ...AllocationInterface) AllocationEntry {
	return AllocationEntry{
		InstanceUID: types.UID(fmt.Sprintf("i%d", n)), Epoch: 1,
		Instance:   AllocationInstance{Namespace: "tenant-a", Name: fmt.Sprintf("web%d.e1", n)},
		MachineUID: types.UID(fmt.Sprintf("m%d", n)), Resources: allocResources(cpu, memory),
		Interfaces: ifaces, State: AllocationReserved, InstanceResourceVersion: "100",
	}
}

// validAllocation is host-1's record: 4 cpu, 8Gi, 2 evpn slots, sriov
// unlimited, one Reserved entry, quarantined InventoryPending.
func validAllocation() *HostAllocation {
	return &HostAllocation{
		ObjectMeta: metav1.ObjectMeta{Name: "host-1"},
		Spec: HostAllocationSpec{
			HostUID: "h-uid",
			Capacity: AllocationCapacity{CPU: resource.MustParse("4"), Memory: resource.MustParse("8Gi"),
				NICs: map[string]int64{"evpn": 2}, UnlimitedNICs: []string{"sriov"}, HostResourceVersion: "18790"},
			Quarantine: &AllocationQuarantine{Reason: QuarantineInventoryPending, Message: "waiting", InventoryNonce: "n1",
				Since: metav1.NewTime(time.Unix(1000, 0))},
			Entries: []AllocationEntry{entry(1, "1", "1Gi", AllocationInterface{Name: "eth0", Attachment: "web1.e1.eth0", Plugin: "evpn"})},
		},
	}
}

func TestHostAllocationValidation(t *testing.T) {
	ctx := context.Background()
	if errs := validAllocation().Validate(ctx); len(errs) > 0 {
		t.Fatalf("the valid record: %v", errs)
	}
	if errs := validAllocation().ValidateUpdate(ctx, validAllocation()); len(errs) > 0 {
		t.Fatalf("the valid record, unchanged: %v", errs)
	}
	full := validAllocation()
	full.Spec.Entries = nil
	for n := range MaxAllocationEntries {
		full.Spec.Entries = append(full.Spec.Entries, entry(n, "1m", "1Mi"))
	}
	if errs := full.Validate(ctx); len(errs) > 0 {
		t.Fatalf("%d entries: %v", MaxAllocationEntries, errs)
	}

	// Each create row breaks one rule of design §4.2.
	for _, tc := range []struct {
		name  string
		spoil func(*HostAllocation)
		want  string
	}{
		{"a name that is no label", func(a *HostAllocation) { a.Name = "host.example" }, "metadata.name"},
		{"no hostUID", func(a *HostAllocation) { a.Spec.HostUID = "" }, "spec.hostUID"},
		{"no cpu", func(a *HostAllocation) { a.Spec.Capacity.CPU = resource.Quantity{} }, "spec.capacity.cpu"},
		{"cpu 0", func(a *HostAllocation) { a.Spec.Capacity.CPU = resource.MustParse("0") }, "spec.capacity.cpu"},
		{"memory negative", func(a *HostAllocation) { a.Spec.Capacity.Memory = resource.MustParse("-1Gi") }, "spec.capacity.memory"},
		{"nics negative", func(a *HostAllocation) { a.Spec.Capacity.NICs["evpn"] = -1 }, "spec.capacity.nics[evpn]"},
		// B7.4b review, I5: an unlimited plugin is named apart from the finite ones.
		{"a plugin both finite and unlimited", func(a *HostAllocation) {
			a.Spec.Capacity.UnlimitedNICs = append(a.Spec.Capacity.UnlimitedNICs, "evpn")
		}, "spec.capacity.unlimitedNICs[1]"},
		{"an unlimited plugin twice", func(a *HostAllocation) { a.Spec.Capacity.UnlimitedNICs = []string{"sriov", "sriov"} }, "spec.capacity.unlimitedNICs[1]"},
		{"an unlimited plugin without a name", func(a *HostAllocation) { a.Spec.Capacity.UnlimitedNICs = []string{""} }, "spec.capacity.unlimitedNICs[0]"},
		{"no hostResourceVersion", func(a *HostAllocation) { a.Spec.Capacity.HostResourceVersion = "" }, "spec.capacity.hostResourceVersion"},
		{"a hostResourceVersion that is no integer", func(a *HostAllocation) { a.Spec.Capacity.HostResourceVersion = "abc" }, "spec.capacity.hostResourceVersion"},
		{"513 entries", func(a *HostAllocation) {
			a.Spec.Entries = nil
			for n := range MaxAllocationEntries + 1 {
				a.Spec.Entries = append(a.Spec.Entries, entry(n, "1m", "1Mi"))
			}
		}, "spec.entries"},
		{"a duplicate key", func(a *HostAllocation) {
			e := entry(1, "1", "1Gi")
			e.MachineUID = "m-other"
			a.Spec.Entries = append(a.Spec.Entries, e)
		}, "spec.entries[1]"},
		{"resources with a third key", func(a *HostAllocation) {
			a.Spec.Entries[0].Resources["nvidia.com/gpu"] = resource.MustParse("1")
		}, "spec.entries[0].resources"},
		{"resources without memory", func(a *HostAllocation) { delete(a.Spec.Entries[0].Resources, corev1.ResourceMemory) }, "spec.entries[0].resources"},
		{"resources of zero cpu", func(a *HostAllocation) { a.Spec.Entries[0].Resources[corev1.ResourceCPU] = resource.MustParse("0") }, "spec.entries[0].resources"},
		{"an interface without a plugin", func(a *HostAllocation) { a.Spec.Entries[0].Interfaces[0].Plugin = "" }, "spec.entries[0].interfaces[0].plugin"},
		{"17 interfaces on an entry", func(a *HostAllocation) {
			for n := 1; n <= MaxInstanceInterfaces; n++ {
				a.Spec.Entries[0].Interfaces = append(a.Spec.Entries[0].Interfaces, AllocationInterface{Name: fmt.Sprintf("eth%d", n), Attachment: fmt.Sprintf("a%d", n), Plugin: "evpn"})
			}
		}, "spec.entries[0].interfaces: Too many"},
		{"a duplicate interface", func(a *HostAllocation) {
			a.Spec.Entries[0].Interfaces = append(a.Spec.Entries[0].Interfaces, a.Spec.Entries[0].Interfaces[0])
		}, "spec.entries[0].interfaces[1]"},
		{"state Released", func(a *HostAllocation) { a.Spec.Entries[0].State = "Released" }, "spec.entries[0].state"},
		{"Reserved without instanceResourceVersion", func(a *HostAllocation) { a.Spec.Entries[0].InstanceResourceVersion = "" }, "spec.entries[0].instanceResourceVersion"},
		{"no instanceUID", func(a *HostAllocation) { a.Spec.Entries[0].InstanceUID = "" }, "spec.entries[0].instanceUID"},
		{"no machineUID", func(a *HostAllocation) { a.Spec.Entries[0].MachineUID = "" }, "spec.entries[0].machineUID"},
		{"an unknown quarantine reason", func(a *HostAllocation) { a.Spec.Quarantine.Reason = "Bored" }, "spec.quarantine.reason"},
		{"RestorePending as a quarantine reason", func(a *HostAllocation) { a.Spec.Quarantine.Reason = "RestorePending" }, "spec.quarantine.reason"},
		{"a quarantine without a nonce", func(a *HostAllocation) { a.Spec.Quarantine.InventoryNonce = "" }, "spec.quarantine.inventoryNonce"},
		{"reasons that do not start with the reason", func(a *HostAllocation) {
			a.Spec.Quarantine.Reasons = []QuarantineReason{QuarantineForeignMachines, QuarantineInventoryPending}
		}, "spec.quarantine.reasons"},
		{"an unknown reason among the reasons", func(a *HostAllocation) {
			a.Spec.Quarantine.Reasons = []QuarantineReason{QuarantineInventoryPending, "Bored"}
		}, "spec.quarantine.reasons[1]"},
		{"a reason twice", func(a *HostAllocation) {
			a.Spec.Quarantine.Reasons = []QuarantineReason{QuarantineInventoryPending, QuarantineInventoryPending}
		}, "spec.quarantine.reasons[1]"},
		{"foreign usage negative", func(a *HostAllocation) { a.Spec.ForeignUsage.NICs = map[string]int64{"evpn": -1} }, "spec.foreignUsage.nics[evpn]"},
		{"foreign usage of no report", func(a *HostAllocation) { a.Spec.ForeignUsage.NICs = map[string]int64{"evpn": 1} }, "spec.foreignUsage.inventorySession"},
		{"a negative inventory sequence", func(a *HostAllocation) { a.Spec.ForeignUsage.InventorySequence = -1 }, "spec.foreignUsage.inventorySequence"},
		// Review minor 5: nothing holds a record's deletion.
		{"a finalizer", func(a *HostAllocation) { a.Finalizers = []string{"example.com/keep"} }, "metadata.finalizers"},
	} {
		a := validAllocation()
		tc.spoil(a)
		if errs := a.Validate(ctx); !strings.Contains(fmt.Sprint(errs), tc.want) {
			t.Errorf("create, %s: %v, want an error on %s", tc.name, errs, tc.want)
		}
	}

	// Each update row changes the valid record in one way design §4.2 forbids.
	bound := func(a *HostAllocation) { a.Spec.Entries[0].State = AllocationBound }
	for _, tc := range []struct {
		name       string
		old, spoil func(*HostAllocation)
		want       string
	}{
		{"hostUID changed", nil, func(a *HostAllocation) { a.Spec.HostUID = "h-uid-2" }, "spec.hostUID"},
		{"hostResourceVersion lowered", nil, func(a *HostAllocation) { a.Spec.Capacity.HostResourceVersion = "18789" }, "spec.capacity.hostResourceVersion"},
		{"an entry's resources changed", nil, func(a *HostAllocation) { a.Spec.Entries[0].Resources = allocResources("2", "1Gi") }, "spec.entries[0].resources"},
		{"an entry's machineUID changed", nil, func(a *HostAllocation) { a.Spec.Entries[0].MachineUID = "m9" }, "spec.entries[0].machineUID"},
		{"an entry's instance changed", nil, func(a *HostAllocation) { a.Spec.Entries[0].Instance.Name = "other.e1" }, "spec.entries[0].instance"},
		{"an entry's adoption changed", nil, func(a *HostAllocation) { a.Spec.Entries[0].Adopted = true }, "spec.entries[0].adopted"},
		{"Bound to Reserved", bound, func(a *HostAllocation) { a.Spec.Entries[0].State = AllocationReserved }, "spec.entries[0].state"},
		{"instanceResourceVersion changed while Bound", bound, func(a *HostAllocation) {
			a.Spec.Entries[0].State = AllocationBound
			a.Spec.Entries[0].InstanceResourceVersion = "101"
		}, "spec.entries[0].instanceResourceVersion"},
		{"instanceResourceVersion changed on the confirm", nil, func(a *HostAllocation) {
			a.Spec.Entries[0].State = AllocationBound
			a.Spec.Entries[0].InstanceResourceVersion = "101"
		}, "spec.entries[0].instanceResourceVersion"},
		{"a Reserved entry's interfaces changed (a changed demand: release, then reserve)", nil, func(a *HostAllocation) {
			a.Spec.Entries[0].Interfaces = nil
		}, "spec.entries[0].interfaces"},
		{"a re-reserve that changes the interfaces", nil, func(a *HostAllocation) {
			a.Spec.Entries[0].InstanceResourceVersion = "101"
			a.Spec.Entries[0].Interfaces[0].Plugin = "sriov"
		}, "spec.entries[0].interfaces"},
		{"lostQuarantineUntil lowered without a reason", func(a *HostAllocation) {
			a.Spec.LostQuarantineUntil = &metav1.Time{Time: time.Unix(5000, 0)}
		}, func(a *HostAllocation) { a.Spec.LostQuarantineUntil = &metav1.Time{Time: time.Unix(4000, 0)} }, "spec.lostQuarantineUntil"},
		{"lostQuarantineUntil cleared without a reason", func(a *HostAllocation) {
			a.Spec.LostQuarantineUntil = &metav1.Time{Time: time.Unix(5000, 0)}
		}, func(a *HostAllocation) { a.Spec.LostQuarantineUntil = nil }, "spec.lostQuarantineUntil"},
		{"a foreign usage report from earlier in its session", func(a *HostAllocation) {
			a.Spec.ForeignUsage = ForeignUsage{InventorySession: "s1", InventorySequence: 5}
		}, func(a *HostAllocation) {
			a.Spec.ForeignUsage = ForeignUsage{InventorySession: "s1", InventorySequence: 4}
		}, "spec.foreignUsage.inventorySequence"},
	} {
		old, cur := validAllocation(), validAllocation()
		if tc.old != nil {
			tc.old(old)
			tc.old(cur)
		}
		tc.spoil(cur)
		if errs := cur.ValidateUpdate(ctx, old); !strings.Contains(fmt.Sprint(errs), tc.want) {
			t.Errorf("update, %s: %v, want an error on %s", tc.name, errs, tc.want)
		}
	}

	// Updates the rules allow.
	for _, tc := range []struct {
		name       string
		old, apply func(*HostAllocation)
	}{
		{"confirm (Reserved to Bound)", nil, bound},
		{"re-reserve (a new instanceResourceVersion, the demand unchanged)", nil, func(a *HostAllocation) { a.Spec.Entries[0].InstanceResourceVersion = "101" }},
		{"a NIC grow on a Bound entry", bound, func(a *HostAllocation) {
			bound(a)
			a.Spec.Entries[0].Interfaces = append(a.Spec.Entries[0].Interfaces, AllocationInterface{Name: "eth1", Attachment: "web1.e1.eth1", Plugin: "sriov"})
		}},
		{"a release (the entry removed)", nil, func(a *HostAllocation) { a.Spec.Entries = nil }},
		{"a reservation added", nil, func(a *HostAllocation) { a.Spec.Entries = append(a.Spec.Entries, entry(2, "1", "1Gi")) }},
		{"hostResourceVersion raised, capacity shrunk", nil, func(a *HostAllocation) {
			a.Spec.Capacity.HostResourceVersion = "18800"
			a.Spec.Capacity.CPU = resource.MustParse("500m")
		}},
		{"the quarantine cleared", nil, func(a *HostAllocation) { a.Spec.Quarantine = nil }},
		{"restorePending set and cleared", nil, func(a *HostAllocation) { a.Spec.RestorePending = true }},
		{"lostQuarantineUntil raised", func(a *HostAllocation) {
			a.Spec.LostQuarantineUntil = &metav1.Time{Time: time.Unix(5000, 0)}
		}, func(a *HostAllocation) { a.Spec.LostQuarantineUntil = &metav1.Time{Time: time.Unix(6000, 0)} }},
		{"lostQuarantineUntil lowered with a reason", func(a *HostAllocation) {
			a.Spec.LostQuarantineUntil = &metav1.Time{Time: time.Unix(5000, 0)}
		}, func(a *HostAllocation) {
			a.Spec.LostQuarantineUntil = &metav1.Time{Time: time.Unix(4000, 0)}
			a.Annotations = map[string]string{AnnotationQuarantineReleaseReason: "the old incarnation's storage is fenced (ticket 42)"}
		}},
		{"a later foreign usage report, or another session's", func(a *HostAllocation) {
			a.Spec.ForeignUsage = ForeignUsage{InventorySession: "s1", InventorySequence: 5}
		}, func(a *HostAllocation) {
			a.Spec.ForeignUsage = ForeignUsage{InventorySession: "s2", InventorySequence: 1}
		}},
	} {
		old, cur := validAllocation(), validAllocation()
		if tc.old != nil {
			tc.old(old)
			tc.old(cur)
		}
		tc.apply(cur)
		if errs := cur.ValidateUpdate(ctx, old); len(errs) > 0 {
			t.Errorf("update, %s: %v", tc.name, errs)
		}
	}
}

// TestHostAllocationDerivedStatus: the registry strategy computes status on
// every write from the spec alone, whatever a client sent (design §4.2).
func TestHostAllocationDerivedStatus(t *testing.T) {
	ctx := context.Background()
	derive := func(spoil func(*HostAllocation)) *HostAllocation {
		a := validAllocation()
		a.Spec.Quarantine = nil
		a.Spec.Entries = []AllocationEntry{
			entry(1, "1", "1Gi", AllocationInterface{Name: "eth0", Attachment: "a", Plugin: "evpn"}),
			entry(2, "2", "2Gi", AllocationInterface{Name: "eth0", Attachment: "b", Plugin: "sriov"}),
		}
		a.Status = HostAllocationStatus{Entries: 99, Conditions: []metav1.Condition{{Type: "Forged", Status: metav1.ConditionTrue}}}
		if spoil != nil {
			spoil(a)
		}
		a.PrepareForCreate(ctx)
		return a
	}
	over := func(a *HostAllocation) bool {
		return meta.IsStatusConditionTrue(a.Status.Conditions, ConditionOvercommitted)
	}

	a := derive(nil)
	if a.Status.Entries != 2 || a.Status.Allocated.CPU.Cmp(resource.MustParse("3")) != 0 ||
		a.Status.Allocated.Memory.Cmp(resource.MustParse("3Gi")) != 0 || a.Status.Allocated.NICs["evpn"] != 1 || a.Status.Allocated.NICs["sriov"] != 1 {
		t.Errorf("allocated: %+v", a.Status)
	}
	if meta.FindStatusCondition(a.Status.Conditions, "Forged") != nil {
		t.Error("a client-sent condition survived")
	}
	if over(a) {
		t.Error("within capacity, but Overcommitted")
	}
	if c := meta.FindStatusCondition(a.Status.Conditions, ConditionAllocationConsistent); c == nil || c.Status != metav1.ConditionTrue {
		t.Errorf("not quarantined: %v", c)
	}
	if a.Status.Available.CPU.Cmp(resource.MustParse("1")) != 0 || a.Status.Available.NICs["evpn"] != 1 {
		t.Errorf("available: %+v", a.Status.Available)
	}
	if _, ok := a.Status.Available.NICs["sriov"]; ok {
		t.Error("an unlimited plugin has a finite availability")
	}
	// A finite plugin of 0 slots is listed, with none (B7.4b review, I5).
	zero := derive(func(a *HostAllocation) { a.Spec.Entries = a.Spec.Entries[:1]; a.Spec.Capacity.NICs["vf"] = 0 })
	if n, ok := zero.Status.Available.NICs["vf"]; !ok || n != 0 || over(zero) {
		t.Errorf("a plugin of 0 slots: available %v, Overcommitted %v", zero.Status.Available.NICs, over(zero))
	}

	for name, spoil := range map[string]func(*HostAllocation){
		"cpu":    func(a *HostAllocation) { a.Spec.Capacity.CPU = resource.MustParse("2") },
		"memory": func(a *HostAllocation) { a.Spec.Capacity.Memory = resource.MustParse("2Gi") },
		"a plugin's slots": func(a *HostAllocation) {
			a.Spec.Entries[1].Interfaces[0].Plugin = "evpn"
			a.Spec.Capacity.NICs["evpn"] = 1
		},
		"an interface on a plugin the capacity lacks": func(a *HostAllocation) { a.Spec.Capacity.UnlimitedNICs = nil },
		// B7.4b review, I5: a finite plugin of 0 slots has none, never unlimited.
		"an interface on a plugin of 0 slots": func(a *HostAllocation) { a.Spec.Capacity.UnlimitedNICs, a.Spec.Capacity.NICs["sriov"] = nil, 0 },
		"foreign usage beyond a finite plugin": func(a *HostAllocation) {
			a.Spec.ForeignUsage = ForeignUsage{NICs: map[string]int64{"evpn": 2}, InventorySession: "s", InventorySequence: 1}
		},
		"foreign usage on a plugin that disappeared": func(a *HostAllocation) {
			a.Spec.Entries[1].Interfaces = nil
			a.Spec.Capacity.UnlimitedNICs = nil
			a.Spec.ForeignUsage = ForeignUsage{NICs: map[string]int64{"sriov": 1}, InventorySession: "s", InventorySequence: 1}
		},
	} {
		if a := derive(spoil); !over(a) {
			t.Errorf("over on %s: not Overcommitted: %+v", name, a.Status)
		}
	}

	// Foreign usage on a finite plugin takes slots; all of them is no room,
	// never unlimited.
	a = derive(func(a *HostAllocation) {
		a.Spec.Entries = nil
		a.Spec.ForeignUsage = ForeignUsage{NICs: map[string]int64{"evpn": 2, "sriov": 9}, InventorySession: "s", InventorySequence: 1}
	})
	if n, ok := a.Status.Available.NICs["evpn"]; !ok || n != 0 || over(a) {
		t.Errorf("every evpn slot foreign: available %v, Overcommitted %v", a.Status.Available.NICs, over(a))
	}
	// Beyond capacity: none available, and Overcommitted.
	a = derive(func(a *HostAllocation) {
		a.Spec.Entries = nil
		a.Spec.ForeignUsage = ForeignUsage{NICs: map[string]int64{"evpn": 3}, InventorySession: "s", InventorySequence: 1}
	})
	if a.Status.Available.NICs["evpn"] != 0 || !over(a) {
		t.Errorf("foreign usage beyond capacity: available %v, Overcommitted %v", a.Status.Available.NICs, over(a))
	}
	// An unlimited plugin is never over, whatever its foreign usage.
	a = derive(func(a *HostAllocation) {
		a.Spec.ForeignUsage = ForeignUsage{NICs: map[string]int64{"sriov": 1000}, InventorySession: "s", InventorySequence: 1}
	})
	if over(a) {
		t.Error("an unlimited plugin's foreign usage made the record Overcommitted")
	}

	q := derive(func(a *HostAllocation) {
		a.Spec.Quarantine = &AllocationQuarantine{Reason: QuarantineMissingReservation, InventoryNonce: "n"}
	})
	if c := meta.FindStatusCondition(q.Status.Conditions, ConditionAllocationConsistent); c == nil || c.Status != metav1.ConditionFalse || c.Reason != string(QuarantineMissingReservation) {
		t.Errorf("quarantined: %v", c)
	}

	// An update derives anew, keeping a condition's transition time while
	// its status holds.
	old := derive(nil)
	cur := old.DeepCopy()
	cur.Status = HostAllocationStatus{}
	cur.Spec.Entries = cur.Spec.Entries[:1]
	cur.PrepareForUpdate(ctx, old)
	if cur.Status.Entries != 1 {
		t.Errorf("update: %+v", cur.Status)
	}
	was := meta.FindStatusCondition(old.Status.Conditions, ConditionOvercommitted)
	is := meta.FindStatusCondition(cur.Status.Conditions, ConditionOvercommitted)
	if is == nil || !is.LastTransitionTime.Equal(&was.LastTransitionTime) {
		t.Errorf("transition time: %v, was %v", is, was)
	}
}

// TestHostAllocationReleaseRecorded: the server records the deadline a
// write lowers (AnnotationQuarantineReleasedUntil), keeps it across every
// other write whatever a client sends, raises it to a later lowered one,
// and drops a client's on create.
func TestHostAllocationReleaseRecorded(t *testing.T) {
	ctx := context.Background()
	at := func(sec int64) *metav1.Time { return &metav1.Time{Time: time.Unix(sec, 0)} }
	write := func(old *HostAllocation, edit func(*HostAllocation)) *HostAllocation {
		cur := old.DeepCopy()
		edit(cur)
		cur.PrepareForUpdate(ctx, old)
		return cur
	}
	released := func(a *HostAllocation) string { return a.Annotations[AnnotationQuarantineReleasedUntil] }

	stored := validAllocation()
	stored.Spec.LostQuarantineUntil = at(5000)
	if got := released(write(stored, func(a *HostAllocation) { a.Spec.LostQuarantineUntil = at(6000) })); got != "" {
		t.Errorf("a raise records a release: %q", got)
	}
	cleared := write(stored, func(a *HostAllocation) { a.Spec.LostQuarantineUntil = nil })
	if got, want := released(cleared), time.Unix(5000, 0).UTC().Format(time.RFC3339); got != want {
		t.Errorf("the cleared deadline: %q, want %q", got, want)
	}
	if got := ReleasedUntil(cleared.Annotations); got == nil || !got.Equal(at(5000)) {
		t.Errorf("ReleasedUntil: %v", got)
	}
	kept := write(cleared, func(a *HostAllocation) {
		a.Annotations[AnnotationQuarantineReleasedUntil] = time.Unix(9000, 0).UTC().Format(time.RFC3339)
	})
	if released(kept) != released(cleared) {
		t.Errorf("a client changed the recorded release: %q", released(kept))
	}
	dropped := write(cleared, func(a *HostAllocation) { delete(a.Annotations, AnnotationQuarantineReleasedUntil) })
	if released(dropped) != released(cleared) {
		t.Errorf("a client dropped the recorded release: %q", released(dropped))
	}
	raised := write(cleared, func(a *HostAllocation) { a.Spec.LostQuarantineUntil = at(7000) })
	lowered := write(raised, func(a *HostAllocation) { a.Spec.LostQuarantineUntil = at(6500) })
	if got := ReleasedUntil(lowered.Annotations); got == nil || !got.Equal(at(7000)) {
		t.Errorf("a later release: %v", got)
	}
	forged := validAllocation()
	forged.Annotations = map[string]string{AnnotationQuarantineReleasedUntil: released(cleared)}
	forged.PrepareForCreate(ctx)
	if released(forged) != "" {
		t.Error("a created record kept a client's recorded release")
	}
}
