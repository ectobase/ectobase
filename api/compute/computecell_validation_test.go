// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package compute

import (
	"context"
	"strings"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

func TestComputeCellValidation(t *testing.T) {
	ok := func() *ComputeCell {
		return &ComputeCell{ObjectMeta: metav1.ObjectMeta{Name: "cell-a"}, Spec: ComputeCellSpec{Pool: "pool-a", Lifecycle: CellActive}}
	}
	if errs := ok().Validate(context.Background()); len(errs) > 0 {
		t.Fatalf("valid cell: %v", errs)
	}
	long := ok()
	long.Name = strings.Repeat("c", 59) // cell-<name> must be a Lease name of ≤ 63
	if errs := long.Validate(context.Background()); len(errs) == 0 {
		t.Error("a name longer than 58 must be refused")
	}
	noPool := ok()
	noPool.Spec.Pool = ""
	if errs := noPool.Validate(context.Background()); len(errs) == 0 {
		t.Error("a cell without pool must be refused")
	}
	retiredNew := ok()
	retiredNew.Spec.Lifecycle = CellRetired
	if errs := retiredNew.Validate(context.Background()); len(errs) == 0 {
		t.Error("a cell is created Active or Cordoned")
	}
	for _, tc := range []struct {
		from, to CellLifecycle
		ok       bool
	}{
		{CellActive, CellCordoned, true}, {CellCordoned, CellActive, true},
		{CellCordoned, CellDraining, true}, {CellDraining, CellCordoned, true},
		{CellDraining, CellRetired, true}, {CellActive, CellRetired, false},
		{CellActive, CellDraining, false}, {CellRetired, CellDraining, true}, // not empty yet: see TestRetiredReturnsToDrainingWhileNotEmpty
		{CellRetired, CellCordoned, false}, {CellRetired, CellActive, false},
		{CellRetired, CellRetired, true}, {CellActive, CellActive, true},
	} {
		old, cur := ok(), ok()
		old.Spec.Lifecycle, cur.Spec.Lifecycle = tc.from, tc.to
		if errs := cur.ValidateUpdate(context.Background(), old); (len(errs) == 0) != tc.ok {
			t.Errorf("%s → %s: %v", tc.from, tc.to, errs)
		}
	}
	moved := ok()
	moved.Spec.Pool = "pool-b"
	if errs := moved.ValidateUpdate(context.Background(), ok()); len(errs) == 0 {
		t.Error("spec.pool is immutable")
	}
	reg := ok()
	reg.Status.Registration = &CellRegistration{CellIdentityUID: "x"}
	if errs := reg.Validate(context.Background()); len(errs) == 0 {
		t.Error("a registration names both UIDs and its time")
	}
	full := ok()
	full.Status.Registration = &CellRegistration{CellIdentityUID: "x", PrincipalUID: "p", RegisteredAt: metav1.Now()}
	if errs := full.Validate(context.Background()); len(errs) > 0 {
		t.Errorf("a full registration: %v", errs)
	}
	neg := ok()
	neg.Status.Health = &CellHealth{Sequence: -1}
	if errs := neg.Validate(context.Background()); len(errs) == 0 {
		t.Error("a negative health sequence must be refused")
	}
	hosted := ok()
	hosted.Status.Hosts = []CellHost{{Name: "h1", UID: "u1", Addresses: []string{"192.0.2.1"}}, {Name: "h1", UID: "u2"}, {Name: "h2", Addresses: []string{"192.0.2.0/24"}}}
	if errs := hosted.Validate(context.Background()); len(errs) != 3 {
		t.Errorf("hosts: %v, want a duplicate, a missing UID and a CIDR", errs)
	}
	provided := ok()
	provided.Status.Providers = []CellProvider{{Kind: "VolumePool", Name: "ceph-a", UID: "u1"}, {Kind: "NetworkPlugin", Name: "evpn", UID: "u2"}}
	if errs := provided.Validate(context.Background()); len(errs) > 0 {
		t.Errorf("providers: %v", errs)
	}
	for name, p := range map[string][]CellProvider{
		"a machine runtime (cell-side only)": {{Kind: "MachineRuntime", Name: "ch", UID: "u"}},
		"no UID":                             {{Kind: "VolumePool", Name: "ceph-a"}},
		"twice":                              {{Kind: "VolumePool", Name: "ceph-a", UID: "u1"}, {Kind: "VolumePool", Name: "ceph-a", UID: "u3"}},
	} {
		c := ok()
		c.Status.Providers = p
		if errs := c.Validate(context.Background()); len(errs) == 0 {
			t.Errorf("%s: admitted", name)
		}
	}
}

func TestMachinePoolCellRefIsSetOnce(t *testing.T) {
	ref := func(n, uid string) *CellReference { return &CellReference{Name: n, UID: types.UID(uid)} }
	old, cur := &MachinePool{}, &MachinePool{Spec: MachinePoolSpec{CellRef: ref("cell-a", "u1")}}
	if errs := cur.ValidateUpdate(context.Background(), old); len(errs) > 0 {
		t.Fatalf("setting the cellRef: %v", errs)
	}
	old.Spec.CellRef = ref("cell-a", "u1")
	cur.Spec.CellRef = ref("cell-a", "u2")
	if errs := cur.ValidateUpdate(context.Background(), old); len(errs) == 0 {
		t.Fatal("a changed cellRef must be refused")
	}
	cur.Spec.CellRef = nil
	if errs := cur.ValidateUpdate(context.Background(), old); len(errs) == 0 {
		t.Fatal("a removed cellRef must be refused")
	}
	if errs := (&MachinePool{Spec: MachinePoolSpec{CellRef: ref("cell-a", "")}}).Validate(context.Background()); len(errs) == 0 {
		t.Fatal("a cellRef names its cell's UID")
	}
}

// A Retired cell that is not empty yet (its Retired condition is not True)
// may go back to Draining: Retired is final only once the cell is empty.
func TestRetiredReturnsToDrainingWhileNotEmpty(t *testing.T) {
	cell := func(l CellLifecycle, retired metav1.ConditionStatus) *ComputeCell {
		c := &ComputeCell{ObjectMeta: metav1.ObjectMeta{Name: "cell-a"}, Spec: ComputeCellSpec{Pool: "pool-a", Lifecycle: l}}
		if retired != "" {
			c.Status.Conditions = []metav1.Condition{{Type: "Retired", Status: retired}}
		}
		return c
	}
	for _, tc := range []struct {
		name    string
		retired metav1.ConditionStatus
		ok      bool
	}{
		{"no Retired condition", "", true},
		{"Retired=False (not empty)", metav1.ConditionFalse, true},
		{"Retired=Unknown", metav1.ConditionUnknown, true},
		{"Retired=True (empty)", metav1.ConditionTrue, false},
	} {
		errs := cell(CellDraining, tc.retired).ValidateUpdate(context.Background(), cell(CellRetired, tc.retired))
		if (len(errs) == 0) != tc.ok {
			t.Errorf("%s: Retired → Draining: %v", tc.name, errs)
		}
		if errs := cell(CellCordoned, tc.retired).ValidateUpdate(context.Background(), cell(CellRetired, tc.retired)); len(errs) == 0 {
			t.Errorf("%s: Retired → Cordoned is admitted", tc.name)
		}
	}
}

// "default" is no cell name: the ServiceAccount default of the cells'
// namespace, which every namespace has, must never be a cell's principal.
func TestDefaultIsNoCellName(t *testing.T) {
	c := &ComputeCell{ObjectMeta: metav1.ObjectMeta{Name: "default"}, Spec: ComputeCellSpec{Pool: "pool-a", Lifecycle: CellActive}}
	if errs := c.Validate(context.Background()); len(errs) == 0 {
		t.Error("a cell named default is admitted")
	}
}
