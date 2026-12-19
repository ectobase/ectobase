// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package centralcell_test

import (
	"context"
	"errors"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apiserver/pkg/authentication/user"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	"github.com/ectobase/ectobase/internal/centralcell"
)

func TestClassify(t *testing.T) {
	cell := func(mut func(*computev1alpha1.ComputeCell)) *computev1alpha1.ComputeCell {
		c := &computev1alpha1.ComputeCell{ObjectMeta: metav1.ObjectMeta{Name: "cell-a", UID: "c1"}, Spec: computev1alpha1.ComputeCellSpec{Pool: "pool-a", Lifecycle: computev1alpha1.CellActive}}
		c.Status.Registration = &computev1alpha1.CellRegistration{CellIdentityUID: "i1", PrincipalUID: "p1"}
		if mut != nil {
			mut(c)
		}
		return c
	}
	pool := &computev1alpha1.MachinePool{ObjectMeta: metav1.ObjectMeta{Name: "pool-a"}, Spec: computev1alpha1.MachinePoolSpec{CellRef: &computev1alpha1.CellReference{Name: "cell-a", UID: "c1"}}}
	cells := func(c ...*computev1alpha1.ComputeCell) []*computev1alpha1.ComputeCell { return c }
	for _, tc := range []struct {
		name   string
		synced bool
		cells  []*computev1alpha1.ComputeCell
		pools  []*computev1alpha1.MachinePool
		uid    string
		want   error
		reg    bool
	}{
		{"not synced", false, cells(cell(nil)), nil, "p1", centralcell.ErrNotSynced, false},
		{"unknown", true, nil, nil, "p1", centralcell.ErrUnknownCell, false},
		{"revoked", true, cells(cell(func(c *computev1alpha1.ComputeCell) { c.Spec.Revoked = true })), nil, "p1", centralcell.ErrRevoked, false},
		{"mismatched pool", true, cells(cell(func(c *computev1alpha1.ComputeCell) { c.Spec.Pool = "pool-b" })), nil, "p1", centralcell.ErrPoolMismatch, false},
		{"pool names another cell UID (recreated cell)", true, cells(cell(func(c *computev1alpha1.ComputeCell) { c.UID = "c2" })), nil, "p1", centralcell.ErrPoolMismatch, false},
		{"pool gone", true, cells(cell(nil)), []*computev1alpha1.MachinePool{}, "p1", centralcell.ErrPoolMismatch, false},
		{"retired and empty", true, cells(cell(func(c *computev1alpha1.ComputeCell) {
			c.Spec.Lifecycle = computev1alpha1.CellRetired
			c.Status.Conditions = []metav1.Condition{{Type: computev1alpha1.ConditionRetired, Status: metav1.ConditionTrue}}
		})), nil, "p1", centralcell.ErrRetired, false},
		{"retired, not empty yet: Draining scope", true, cells(cell(func(c *computev1alpha1.ComputeCell) {
			c.Spec.Lifecycle = computev1alpha1.CellRetired
			c.Status.Conditions = []metav1.Condition{{Type: computev1alpha1.ConditionRetired, Status: metav1.ConditionFalse}}
		})), nil, "p1", nil, true},
		{"retired, not checked yet: Draining scope", true, cells(cell(func(c *computev1alpha1.ComputeCell) { c.Spec.Lifecycle = computev1alpha1.CellRetired })), nil, "p1", nil, true},
		{"active with a stale Retired=True", true, cells(cell(func(c *computev1alpha1.ComputeCell) {
			c.Status.Conditions = []metav1.Condition{{Type: computev1alpha1.ConditionRetired, Status: metav1.ConditionTrue}}
		})), nil, "p1", nil, true},
		{"principal UID", true, cells(cell(nil)), nil, "p2", centralcell.ErrPrincipalMismatch, false},
		{"no UID", true, cells(cell(nil)), nil, "", centralcell.ErrNoUID, false},
		{"no UID, unregistered", true, cells(cell(func(c *computev1alpha1.ComputeCell) { c.Status.Registration = nil })), nil, "", centralcell.ErrNoUID, false},
		{"valid", true, cells(cell(nil)), nil, "p1", nil, true},
		{"cordoned is valid", true, cells(cell(func(c *computev1alpha1.ComputeCell) { c.Spec.Lifecycle = computev1alpha1.CellCordoned })), nil, "p1", nil, true},
		{"draining is valid", true, cells(cell(func(c *computev1alpha1.ComputeCell) { c.Spec.Lifecycle = computev1alpha1.CellDraining })), nil, "p1", nil, true},
		{"deleting, not retired, is valid", true, cells(cell(func(c *computev1alpha1.ComputeCell) { c.DeletionTimestamp = &metav1.Time{} })), nil, "p1", nil, true},
		{"unregistered: any UID, registration scope", true, cells(cell(func(c *computev1alpha1.ComputeCell) { c.Status.Registration = nil })), nil, "p9", nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pools := tc.pools
			if pools == nil {
				pools = []*computev1alpha1.MachinePool{pool}
			}
			x := centralcell.NewStaticIndex(tc.synced, tc.cells, pools)
			for _, decide := range []func() (centralcell.Scope, error){
				func() (centralcell.Scope, error) {
					return x.Classify(context.Background(), "cell-a", types.UID(tc.uid))
				},
				func() (centralcell.Scope, error) { return x.Peek("cell-a", types.UID(tc.uid)) },
			} {
				s, err := decide()
				if !errors.Is(err, tc.want) {
					t.Fatalf("err %v, want %v", err, tc.want)
				}
				if err == nil && (s.Pool != "pool-a" || s.Cell != "cell-a" || s.Registered != tc.reg) {
					t.Fatalf("scope %+v", s)
				}
			}
		})
	}
}

func TestClassifyWaitsForTheBarrier(t *testing.T) {
	barrierErr := errors.New("behind etcd")
	x := centralcell.NewIndex(func() bool { return true }, centralcell.NewCellSource(), centralcell.NewPoolSource(),
		func(context.Context) (uint64, error) { return 0, barrierErr })
	if _, err := x.Classify(context.Background(), "cell-a", "p1"); !errors.Is(err, barrierErr) {
		t.Fatalf("Classify decided past a failing barrier: %v", err)
	}
	if _, err := x.Peek("cell-a", "p1"); !errors.Is(err, centralcell.ErrUnknownCell) {
		t.Fatalf("Peek waits for no barrier: %v", err)
	}
}

func TestCellOf(t *testing.T) {
	for _, tc := range []struct {
		name string
		cell string
		ok   bool
	}{
		{"system:serviceaccount:ectobase-cells:cell-a", "cell-a", true},
		{"system:serviceaccount:ectobase-cells:Not_A_Valid_Name", "Not_A_Valid_Name", true},
		{"system:serviceaccount:ectobase-cells:", "", false},
		{"system:serviceaccount:ectobase-cell-agents:cell-a", "", false},
		{"system:serviceaccount:ectobase-cellsx:cell-a", "", false},
		{"cell-a", "", false},
	} {
		cell, ok := centralcell.CellOf(&user.DefaultInfo{Name: tc.name, UID: "u"})
		if cell != tc.cell || ok != tc.ok {
			t.Errorf("%s: got (%q, %v), want (%q, %v)", tc.name, cell, ok, tc.cell, tc.ok)
		}
	}
	if _, ok := centralcell.CellOf(nil); ok {
		t.Error("no user is a principal")
	}
	// The coarse ClusterRole is bound to the cells' namespace's group: any
	// identity carrying it is a principal, and one whose name names no
	// cell is one of no cell (denied everything).
	group := []string{"system:authenticated", "system:serviceaccounts:ectobase-cells"}
	for _, tc := range []struct {
		name string
		cell string
	}{
		{"system:serviceaccount:ectobase-cells:cell-a", "cell-a"},
		{"mallory", ""},
		{"system:serviceaccount:ectobase-cells:", ""},
		{"system:serviceaccount:other:cell-a", ""},
	} {
		cell, ok := centralcell.CellOf(&user.DefaultInfo{Name: tc.name, UID: "u", Groups: group})
		if cell != tc.cell || !ok {
			t.Errorf("%s in the cells' group: got (%q, %v), want (%q, true)", tc.name, cell, ok, tc.cell)
		}
	}
	if centralcell.UIDOf(&user.DefaultInfo{UID: "u1"}) != "u1" {
		t.Error("UIDOf")
	}
}
