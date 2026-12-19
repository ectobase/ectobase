// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package centralcell_test

import (
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"

	"github.com/ectobase/ectobase/api/compute"
	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	"github.com/ectobase/ectobase/internal/centralcell"
	"github.com/ectobase/ectobase/internal/fence"
)

func TestCellRevocations(t *testing.T) {
	base := func() *computev1alpha1.ComputeCell {
		c := &computev1alpha1.ComputeCell{ObjectMeta: metav1.ObjectMeta{Name: "cell-a", UID: "c1"}, Spec: computev1alpha1.ComputeCellSpec{Pool: "pool-a", Lifecycle: computev1alpha1.CellActive}}
		c.Status.Registration = &computev1alpha1.CellRegistration{CellIdentityUID: "i1", PrincipalUID: "p1"}
		return c
	}
	src := centralcell.NewCellSource()
	src.Reset([]*computev1alpha1.ComputeCell{base()})
	for _, tc := range []struct {
		name    string
		mut     func(*computev1alpha1.ComputeCell)
		revokes bool
	}{
		{"nothing", func(*computev1alpha1.ComputeCell) {}, false},
		{"health only", func(c *computev1alpha1.ComputeCell) { c.Status.Health = &computev1alpha1.CellHealth{Sequence: 9} }, false},
		{"a condition", func(c *computev1alpha1.ComputeCell) {
			c.Status.Conditions = []metav1.Condition{{Type: "Connected", Status: metav1.ConditionTrue}}
		}, false},
		{"a label", func(c *computev1alpha1.ComputeCell) { c.Labels = map[string]string{"a": "b"} }, false},
		{"registration replaced", func(c *computev1alpha1.ComputeCell) { c.Status.Registration.CellIdentityUID = "i2" }, true},
		{"principal UID", func(c *computev1alpha1.ComputeCell) { c.Status.Registration.PrincipalUID = "p2" }, true},
		{"registration reset", func(c *computev1alpha1.ComputeCell) { c.Status.Registration = nil }, true},
		{"revoked", func(c *computev1alpha1.ComputeCell) { c.Spec.Revoked = true }, true},
		{"lifecycle", func(c *computev1alpha1.ComputeCell) { c.Spec.Lifecycle = computev1alpha1.CellCordoned }, true},
		{"retired", func(c *computev1alpha1.ComputeCell) { c.Spec.Lifecycle = computev1alpha1.CellRetired }, true},
		{"the Retired condition turns True", func(c *computev1alpha1.ComputeCell) {
			c.Status.Conditions = []metav1.Condition{{Type: computev1alpha1.ConditionRetired, Status: metav1.ConditionTrue}}
		}, true},
		{"the Retired condition is False", func(c *computev1alpha1.ComputeCell) {
			c.Status.Conditions = []metav1.Condition{{Type: computev1alpha1.ConditionRetired, Status: metav1.ConditionFalse}}
		}, false},
		{"deleting", func(c *computev1alpha1.ComputeCell) { c.DeletionTimestamp = &metav1.Time{} }, true},
		{"pool", func(c *computev1alpha1.ComputeCell) { c.Spec.Pool = "pool-b" }, true},
		{"recreated (UID)", func(c *computev1alpha1.ComputeCell) { c.UID = "c2" }, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := base()
			tc.mut(c)
			revs, err := src.Apply(watch.Event{Type: watch.Modified, Object: withRV(c, 11)})
			if err != nil {
				t.Fatal(err)
			}
			if got := len(revs) == 1 && revs[0] == (fence.Revocation{Subject: "cell-a", Revision: 11}); got != tc.revokes {
				t.Fatalf("revocations %v", revs)
			}
			if g := src.Get("cell-a"); g == nil || g.UID != c.UID || g.ResourceVersion != "11" {
				t.Fatalf("the source holds %+v", g)
			}
			src.Reset([]*computev1alpha1.ComputeCell{base()}) // each row from the same state
		})
	}
	revs, _ := src.Apply(watch.Event{Type: watch.Deleted, Object: withRV(base(), 12)})
	if len(revs) != 1 || revs[0].Subject != "cell-a" || revs[0].Revision != 12 || src.Get("cell-a") != nil {
		t.Fatalf("a deletion revokes and forgets: %v", revs)
	}
	revs, _ = src.Apply(watch.Event{Type: watch.Added, Object: withRV(base(), 13)})
	if len(revs) != 1 || revs[0].Subject != "cell-a" {
		t.Fatalf("a creation over no known cell revokes (a recreation between lists): %v", revs)
	}
	if _, err := src.Apply(watch.Event{Type: watch.Modified, Object: base()}); err == nil {
		t.Fatal("an event without a resourceVersion is applied")
	}
}

func TestCellSourceTakesInternalObjects(t *testing.T) {
	src := centralcell.NewCellSource()
	if err := src.ResetList(&compute.ComputeCellList{Items: []compute.ComputeCell{{ObjectMeta: metav1.ObjectMeta{Name: "cell-a", UID: "c1"},
		Spec: compute.ComputeCellSpec{Pool: "pool-a", Lifecycle: compute.CellActive}}}}); err != nil {
		t.Fatal(err)
	}
	if c := src.Get("cell-a"); c == nil || c.Spec.Pool != "pool-a" {
		t.Fatalf("got %+v", c)
	}
	in := &compute.ComputeCell{ObjectMeta: metav1.ObjectMeta{Name: "cell-a", UID: "c1", ResourceVersion: "5"},
		Spec:   compute.ComputeCellSpec{Pool: "pool-a", Lifecycle: compute.CellActive},
		Status: compute.ComputeCellStatus{Registration: &compute.CellRegistration{CellIdentityUID: "i1", PrincipalUID: "p1"}}}
	revs, err := src.Apply(watch.Event{Type: watch.Modified, Object: in})
	if err != nil || !sameSubjects(revs, "cell-a") {
		t.Fatalf("revs %v, err %v", revs, err)
	}
	if c := src.Get("cell-a"); c.Status.Registration == nil || c.Status.Registration.PrincipalUID != "p1" {
		t.Fatalf("got %+v", c)
	}
}

func TestPoolRevocations(t *testing.T) {
	src := centralcell.NewPoolSource()
	pool := func(cell, uid string) *computev1alpha1.MachinePool {
		p := &computev1alpha1.MachinePool{ObjectMeta: metav1.ObjectMeta{Name: "pool-a"}}
		if cell != "" {
			p.Spec.CellRef = &computev1alpha1.CellReference{Name: cell, UID: types.UID(uid)}
		}
		return p
	}
	src.Reset([]*computev1alpha1.MachinePool{pool("cell-a", "c1")})
	revs, _ := src.Apply(watch.Event{Type: watch.Modified, Object: withRV(pool("cell-a", "c1"), 11)}) // status only
	if len(revs) != 0 {
		t.Fatalf("an unchanged binding revokes nothing: %v", revs)
	}
	revs, _ = src.Apply(watch.Event{Type: watch.Modified, Object: withRV(pool("cell-a", "c2"), 12)}) // a restore could do it
	if !sameSubjects(revs, "cell-a") {
		t.Fatalf("a changed cell UID revokes the cell: %v", revs)
	}
	revs, _ = src.Apply(watch.Event{Type: watch.Modified, Object: withRV(pool("cell-b", "c9"), 13)})
	if !sameSubjects(revs, "cell-a", "cell-b") {
		t.Fatalf("a changed binding revokes both cells: %v", revs)
	}
	revs, _ = src.Apply(watch.Event{Type: watch.Modified, Object: withRV(pool("", ""), 14)})
	if !sameSubjects(revs, "cell-b") {
		t.Fatalf("a removed binding revokes its cell: %v", revs)
	}
	revs, _ = src.Apply(watch.Event{Type: watch.Modified, Object: withRV(pool("cell-b", "c9"), 15)})
	if !sameSubjects(revs, "cell-b") {
		t.Fatalf("a new binding revokes its cell: %v", revs)
	}
	revs, _ = src.Apply(watch.Event{Type: watch.Deleted, Object: withRV(pool("cell-b", "c9"), 16)})
	if !sameSubjects(revs, "cell-b") || src.Get("pool-a") != nil {
		t.Fatalf("a deleted pool revokes its cell: %v", revs)
	}
	if err := src.ResetList(&compute.MachinePoolList{Items: []compute.MachinePool{{ObjectMeta: metav1.ObjectMeta{Name: "pool-x"},
		Spec: compute.MachinePoolSpec{CellRef: &compute.CellReference{Name: "cell-x", UID: "cx"}}}}}); err != nil {
		t.Fatal(err)
	}
	if p := src.Get("pool-x"); p == nil || p.Spec.CellRef.Name != "cell-x" {
		t.Fatalf("got %+v", p)
	}
}
