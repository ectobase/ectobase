// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package centralcell_test

import (
	"context"
	"errors"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apiserver/pkg/authentication/user"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	"github.com/ectobase/ectobase/internal/centralcell"
)

// userA is the user name of the cell cell-a with the UID c1.
const userA = "ectobase:cell:cell-a:c1:0"

func TestClassify(t *testing.T) {
	cell := func(mut func(*computev1alpha1.ComputeCell)) *computev1alpha1.ComputeCell {
		c := &computev1alpha1.ComputeCell{ObjectMeta: metav1.ObjectMeta{Name: "cell-a", UID: "c1"}, Spec: computev1alpha1.ComputeCellSpec{Lifecycle: computev1alpha1.CellActive}}
		c.Status.Registration = &computev1alpha1.CellRegistration{CellIdentityUID: "i1"}
		if mut != nil {
			mut(c)
		}
		return c
	}
	cells := func(c ...*computev1alpha1.ComputeCell) []*computev1alpha1.ComputeCell { return c }
	for _, tc := range []struct {
		name   string
		synced bool
		cells  []*computev1alpha1.ComputeCell
		user   string
		want   error
		reg    bool
	}{
		{"not synced", false, cells(cell(nil)), userA, centralcell.ErrNotSynced, false},
		{"unknown", true, nil, userA, centralcell.ErrUnknownCell, false},
		{"revoked", true, cells(cell(func(c *computev1alpha1.ComputeCell) { c.Spec.Revoked = true })), userA, centralcell.ErrRevoked, false},
		{"retired and empty", true, cells(cell(func(c *computev1alpha1.ComputeCell) {
			c.Spec.Lifecycle = computev1alpha1.CellRetired
			c.Status.Conditions = []metav1.Condition{{Type: computev1alpha1.ConditionRetired, Status: metav1.ConditionTrue}}
		})), userA, centralcell.ErrRetired, false},
		{"retired, not empty yet: Draining scope", true, cells(cell(func(c *computev1alpha1.ComputeCell) {
			c.Spec.Lifecycle = computev1alpha1.CellRetired
			c.Status.Conditions = []metav1.Condition{{Type: computev1alpha1.ConditionRetired, Status: metav1.ConditionFalse}}
		})), userA, nil, true},
		{"retired, not checked yet: Draining scope", true, cells(cell(func(c *computev1alpha1.ComputeCell) { c.Spec.Lifecycle = computev1alpha1.CellRetired })), userA, nil, true},
		{"active with a stale Retired=True", true, cells(cell(func(c *computev1alpha1.ComputeCell) {
			c.Status.Conditions = []metav1.Condition{{Type: computev1alpha1.ConditionRetired, Status: metav1.ConditionTrue}}
		})), userA, nil, true},
		{"an earlier cell of the name", true, cells(cell(nil)), "ectobase:cell:cell-a:c0:0", centralcell.ErrPrincipalMismatch, false},
		{"a higher number", true, cells(cell(nil)), "ectobase:cell:cell-a:c1:1", centralcell.ErrPrincipalMismatch, false},
		{"an earlier number", true, cells(cell(func(c *computev1alpha1.ComputeCell) { c.Spec.CredentialGeneration = 1 })), userA, centralcell.ErrPrincipalMismatch, false},
		{"the name alone", true, cells(cell(nil)), "ectobase:cell:cell-a", centralcell.ErrPrincipalMismatch, false},
		{"unregistered, an earlier cell of the name", true, cells(cell(func(c *computev1alpha1.ComputeCell) { c.Status.Registration = nil })), "ectobase:cell:cell-a:c0:0", centralcell.ErrPrincipalMismatch, false},
		{"valid", true, cells(cell(nil)), userA, nil, true},
		{"cordoned is valid", true, cells(cell(func(c *computev1alpha1.ComputeCell) { c.Spec.Lifecycle = computev1alpha1.CellCordoned })), userA, nil, true},
		{"draining is valid", true, cells(cell(func(c *computev1alpha1.ComputeCell) { c.Spec.Lifecycle = computev1alpha1.CellDraining })), userA, nil, true},
		{"deleting, not retired, is valid", true, cells(cell(func(c *computev1alpha1.ComputeCell) { c.DeletionTimestamp = &metav1.Time{} })), userA, nil, true},
		{"unregistered: registration scope", true, cells(cell(func(c *computev1alpha1.ComputeCell) { c.Status.Registration = nil })), userA, nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			x := centralcell.NewStaticIndex(tc.synced, tc.cells)
			for _, decide := range []func() (centralcell.Scope, error){
				func() (centralcell.Scope, error) {
					return x.Classify(context.Background(), "cell-a", tc.user)
				},
				func() (centralcell.Scope, error) { return x.Peek("cell-a", tc.user) },
			} {
				s, err := decide()
				if !errors.Is(err, tc.want) {
					t.Fatalf("err %v, want %v", err, tc.want)
				}
				if err == nil && (s.CellUID != "c1" || s.Cell != "cell-a" || s.Registered != tc.reg) {
					t.Fatalf("scope %+v", s)
				}
			}
		})
	}
}

func TestClassifyWaitsForTheBarrier(t *testing.T) {
	barrierErr := errors.New("behind etcd")
	x := centralcell.NewIndex(func() bool { return true }, centralcell.NewCellSource(),
		func(context.Context) (uint64, error) { return 0, barrierErr })
	if _, err := x.Classify(context.Background(), "cell-a", userA); !errors.Is(err, barrierErr) {
		t.Fatalf("Classify decided past a failing barrier: %v", err)
	}
	if _, err := x.Peek("cell-a", userA); !errors.Is(err, centralcell.ErrUnknownCell) {
		t.Fatalf("Peek waits for no barrier: %v", err)
	}
}

func TestCellOf(t *testing.T) {
	for _, tc := range []struct {
		name string
		cell string
		ok   bool
	}{
		{userA, "cell-a", true},
		{"ectobase:cell:cell-a", "cell-a", true},
		{"ectobase:cell:Not_A_Valid_Name:c1:0", "Not_A_Valid_Name", true},
		{"ectobase:cell:", "", true},
		{"ectobase:cells:cell-a:c1:0", "", false},
		{"system:serviceaccount:ectobase-cells:cell-a", "", false},
		{"cell-a", "", false},
	} {
		cell, ok := centralcell.CellOf(&user.DefaultInfo{Name: tc.name})
		if cell != tc.cell || ok != tc.ok {
			t.Errorf("%s: got (%q, %v), want (%q, %v)", tc.name, cell, ok, tc.cell, tc.ok)
		}
	}
	if _, ok := centralcell.CellOf(nil); ok {
		t.Error("no user is a principal")
	}
	// The coarse ClusterRole is bound to the cells' group: any
	// identity carrying it is a principal, and one whose name names no
	// cell is one of no cell (denied everything).
	group := []string{"system:authenticated", "ectobase:cells"}
	for _, tc := range []struct {
		name string
		cell string
	}{
		{userA, "cell-a"},
		{"mallory", ""},
		{"ectobase:cell:", ""},
		{"system:serviceaccount:other:cell-a", ""},
	} {
		cell, ok := centralcell.CellOf(&user.DefaultInfo{Name: tc.name, Groups: group})
		if cell != tc.cell || !ok {
			t.Errorf("%s in the cells' group: got (%q, %v), want (%q, true)", tc.name, cell, ok, tc.cell)
		}
	}
}
