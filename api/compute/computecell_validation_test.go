// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package compute

import (
	"context"
	"fmt"
	"strings"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestComputeCellValidation(t *testing.T) {
	ok := func() *ComputeCell {
		return &ComputeCell{ObjectMeta: metav1.ObjectMeta{Name: "cell-a"}, Spec: ComputeCellSpec{Lifecycle: CellActive}}
	}
	if errs := ok().Validate(context.Background()); len(errs) > 0 {
		t.Fatalf("valid cell: %v", errs)
	}
	long := ok()
	long.Name = strings.Repeat("c", 59) // cell-<name> must be a Lease name of ≤ 63
	if errs := long.Validate(context.Background()); len(errs) == 0 {
		t.Error("a name longer than 58 must be refused")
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
	negative := ok()
	negative.Spec.CredentialGeneration = -1
	if errs := negative.Validate(context.Background()); len(errs) == 0 {
		t.Error("a negative credentialGeneration")
	}
	raised := ok()
	raised.Spec.CredentialGeneration = 2
	if errs := raised.ValidateUpdate(context.Background(), ok()); len(errs) > 0 {
		t.Errorf("raising credentialGeneration: %v", errs)
	}
	if errs := ok().ValidateUpdate(context.Background(), raised); len(errs) == 0 {
		t.Error("a lower credentialGeneration gives earlier certificates their rights back")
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

// A Retired cell that is not empty yet (its Retired condition is not True)
// may go back to Draining: Retired is final only once the cell is empty.
func TestRetiredReturnsToDrainingWhileNotEmpty(t *testing.T) {
	cell := func(l CellLifecycle, retired metav1.ConditionStatus) *ComputeCell {
		c := &ComputeCell{ObjectMeta: metav1.ObjectMeta{Name: "cell-a"}, Spec: ComputeCellSpec{Lifecycle: l}}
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
	c := &ComputeCell{ObjectMeta: metav1.ObjectMeta{Name: "default"}, Spec: ComputeCellSpec{Lifecycle: CellActive}}
	if errs := c.Validate(context.Background()); len(errs) == 0 {
		t.Error("a cell named default is admitted")
	}
}

// What a range may be is hostrange's (its own tests); here, that a cell's are
// held to it, and that they never change.
func TestHostRangesValidation(t *testing.T) {
	ctx := context.Background()
	cell := func(ranges ...string) *ComputeCell {
		return &ComputeCell{ObjectMeta: metav1.ObjectMeta{Name: "cell-a"}, Spec: ComputeCellSpec{Lifecycle: CellActive, HostRanges: ranges}}
	}
	many := make([]string, 65)
	for i := range many {
		many[i] = fmt.Sprintf("10.1.%d.0/24", i)
	}
	for _, valid := range [][]string{nil, {"10.1.0.0/24", "fd00:1::/64"}, many[:64]} {
		if errs := cell(valid...).Validate(ctx); len(errs) > 0 {
			t.Errorf("%v: %v", valid, errs)
		}
	}
	for want, ranges := range map[string][]string{
		"spec.hostRanges[1]": {"10.1.0.0/24", "10.2.0.7/24"},
		"spec.hostRanges[0]": {"127.0.0.0/8"},
		"overlaps":           {"10.1.0.0/24", "10.1.0.7/32"},
		"at most 64":         many,
	} {
		if errs := cell(ranges...).Validate(ctx); !strings.Contains(fmt.Sprint(errs), want) {
			t.Errorf("%v: %v, want %s", ranges, errs, want)
		}
	}
	for _, change := range [][2]*ComputeCell{
		{cell("10.1.0.0/24"), cell("10.1.0.0/24", "10.2.0.0/24")},
		{cell("10.1.0.0/24", "10.2.0.0/24"), cell("10.1.0.0/24")},
		{cell("10.1.0.0/24"), cell()},
		{cell(), cell("10.1.0.0/24")},
	} {
		if errs := change[1].ValidateUpdate(ctx, change[0]); !strings.Contains(fmt.Sprint(errs), "immutable") {
			t.Errorf("%v to %v: %v", change[0].Spec.HostRanges, change[1].Spec.HostRanges, errs)
		}
	}
	same := cell("10.1.0.0/24")
	same.Spec.Lifecycle = CellCordoned
	if errs := same.ValidateUpdate(ctx, cell("10.1.0.0/24")); len(errs) > 0 {
		t.Errorf("another change: %v", errs)
	}
}
