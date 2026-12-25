// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package hostscheduler

import (
	"fmt"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	apitypes "k8s.io/apimachinery/pkg/types"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

// record is host name's cleared record of incarnation hu-<name>: 4 cpu,
// 8Gi, holding entries of 1 cpu and 1Gi of Machines m<n>.
func record(name string, entries int) *runtimev1alpha1.HostAllocation {
	r := &runtimev1alpha1.HostAllocation{ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: runtimev1alpha1.HostAllocationSpec{HostUID: apitypes.UID("hu-" + name),
			Capacity: runtimev1alpha1.AllocationCapacity{CPU: resource.MustParse("4"), Memory: resource.MustParse("8Gi")}}}
	for n := range entries {
		r.Spec.Entries = append(r.Spec.Entries, runtimev1alpha1.AllocationEntry{InstanceUID: apitypes.UID(fmt.Sprintf("i%d", n)), Epoch: 1,
			MachineUID: apitypes.UID(fmt.Sprintf("m%d", n)), Resources: res("1", "1Gi"), State: runtimev1alpha1.AllocationBound})
	}
	return r
}

// TestFromRecords (B7.4b.11 Step 1): a host is a candidate only with a
// cleared record of its incarnation that has room; its capacity and usage
// are the record's.
func TestFromRecords(t *testing.T) {
	host := func(name string) HostInfo {
		return HostInfo{Name: name, UID: apitypes.UID("hu-" + name), Capacity: res("64", "64Gi")}
	}
	full := record("full", 0)
	full.Spec.Capacity.CPU, full.Spec.Capacity.Memory = resource.MustParse("1000"), resource.MustParse("1Ti")
	for n := range runtimev1alpha1.MaxAllocationEntries {
		full.Spec.Entries = append(full.Spec.Entries, runtimev1alpha1.AllocationEntry{InstanceUID: apitypes.UID(fmt.Sprintf("f%d", n)), Epoch: 1,
			MachineUID: apitypes.UID(fmt.Sprintf("mf%d", n)), Resources: res("1m", "1Mi"), State: runtimev1alpha1.AllocationBound})
	}
	quarantined := record("quarantined", 0)
	quarantined.Spec.Quarantine = &runtimev1alpha1.AllocationQuarantine{Reason: runtimev1alpha1.QuarantineInventoryPending, InventoryNonce: "n"}
	restoring := record("restoring", 0)
	restoring.Spec.RestorePending = true
	retired := record("retired", 0)
	retired.Spec.HostUID = "hu-old"
	over := record("over", 1)
	over.Spec.Capacity.CPU = resource.MustParse("500m")
	records := map[string]*runtimev1alpha1.HostAllocation{"a": record("a", 2), "full": full, "quarantined": quarantined,
		"restoring": restoring, "retired": retired, "over": over}

	hosts := []HostInfo{host("a"), host("full"), host("quarantined"), host("restoring"), host("retired"), host("missing"), host("over")}
	got, misfits := FromRecords(hosts, records, "")
	if len(got) != 1 || got[0].Name != "a" {
		t.Fatalf("candidates %v", hostNames(got))
	}
	if free := Free(got[0]); free.Cpu().String() != "2" || free.Memory().String() != "6Gi" {
		t.Errorf("a's room is its record's: %v", free)
	}
	reasons := map[string]string{}
	for _, m := range misfits {
		reasons[m.Host] = m.Reason
	}
	for h, want := range map[string]string{"full": "entry limit", "quarantined": "quarantined", "restoring": "restore",
		"retired": "incarnation", "missing": "no allocation record", "over": "Overcommitted"} {
		if !strings.Contains(reasons[h], want) {
			t.Errorf("%s: %q, want %q", h, reasons[h], want)
		}
	}
}

// TestRecordSiblings: two copies of one Machine never share a host, as the
// records' entries show it (B7.4b.11 Step 1).
func TestRecordSiblings(t *testing.T) {
	records := map[string]*runtimev1alpha1.HostAllocation{"a": record("a", 2), "b": record("b", 1)}
	if got := RecordSiblings(records, "m1", "i-other"); !got.Has("a") || got.Has("b") {
		t.Errorf("m1's hosts: %v", got)
	}
	// The instance's own entry is no sibling.
	if got := RecordSiblings(records, "m1", "i1"); got.Has("a") {
		t.Errorf("an instance is its own sibling: %v", got)
	}
	// Nor is the one that holds the place for it.
	if got := RecordSiblings(records, "m1", "i-other", "i1"); got.Has("a") {
		t.Errorf("m1's hosts without the held place: %v", got)
	}
}

// TestHeldRoomIsFree: the room that is held for an instance counts as free for it, and
// for nobody else.
func TestHeldRoomIsFree(t *testing.T) {
	rec := record("a", 2)
	rec.Spec.Capacity.NICs = map[string]int64{"evpn": 1}
	rec.Spec.Entries[1].Interfaces = []runtimev1alpha1.AllocationInterface{{Name: "eth0", Plugin: "evpn"}}
	hosts, records := []HostInfo{{Name: "a", UID: "hu-a"}}, map[string]*runtimev1alpha1.HostAllocation{"a": rec}
	for held, want := range map[apitypes.UID]struct {
		cpu  string
		nics int64
	}{"": {"2", 1}, "i1": {"3", 0}} {
		got, misfits := FromRecords(hosts, records, "i-new", held)
		if len(got) != 1 {
			t.Fatalf("held %q: %+v", held, misfits)
		}
		if free := Free(got[0]); free.Cpu().String() != want.cpu {
			t.Errorf("held %q: %s cpu free, want %s", held, free.Cpu(), want.cpu)
		}
		if used := PluginUsageOf(records, held)["a"]["evpn"]; used != want.nics {
			t.Errorf("held %q: %d slots used, want %d", held, used, want.nics)
		}
	}
}
