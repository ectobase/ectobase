// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package lifecycle

import (
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/controllers/instance"
)

// drained is a central with the Machines of names in one cell, which has no place for
// them off their hosts.
type drained struct {
	*testing.T
	*Reconciler
	now time.Time
}

func newDrained(t *testing.T, names ...string) *drained {
	t.Helper()
	d := &drained{T: t, now: time.Date(2026, 12, 26, 10, 0, 0, 0, time.UTC)}
	objs := []client.Object{&computev1alpha1.ComputeCell{ObjectMeta: metav1.ObjectMeta{Name: "cell-a", UID: "cell-uid"}}}
	for _, name := range names {
		m := testMachine()
		m.Name, m.UID = name, types.UID(name+"-uid")
		m.Status.Epoch, m.Status.DelegatedUpToEpoch = 1, 1+runtimev1alpha1.DelegatedEpochs
		a := &runtimev1alpha1.MachineInstance{
			ObjectMeta: metav1.ObjectMeta{Namespace: m.Namespace, Name: instance.InstanceName(m, 1), UID: types.UID(name + "-e1"),
				Labels: map[string]string{runtimev1alpha1.LabelMachineUID: string(m.UID)}},
			Spec: runtimev1alpha1.MachineInstanceSpec{MachineRef: runtimev1alpha1.MachineReference{Name: name, UID: m.UID}, Epoch: 1,
				Role: runtimev1alpha1.RoleAssignment, CellRef: &runtimev1alpha1.CellObjectReference{Name: "cell-a", UID: "cell-uid"}},
			Status: runtimev1alpha1.MachineInstanceStatus{Delegation: &runtimev1alpha1.InstanceDelegationStatus{Phase: runtimev1alpha1.DelegationPhaseActive}},
		}
		meta.SetStatusCondition(&a.Status.Conditions, metav1.Condition{Type: runtimev1alpha1.ConditionMigrationRequested, Status: metav1.ConditionTrue, Reason: runtimev1alpha1.ReasonNoPlaceInCell})
		objs = append(objs, m, a)
	}
	c := fake.NewClientBuilder().WithScheme(testScheme()).WithObjects(objs...).WithStatusSubresource(&computev1alpha1.Machine{}, &runtimev1alpha1.MachineInstance{}).Build()
	d.Reconciler = &Reconciler{Client: c, APIReader: c, Now: func() time.Time { return d.now }}
	return d
}

func (d *drained) machine(name string) *computev1alpha1.Machine {
	d.Helper()
	m := &computev1alpha1.Machine{}
	if err := d.Get(d.Context(), client.ObjectKey{Namespace: "tenant-a", Name: name}, m); err != nil {
		d.Fatal(err)
	}
	return m
}

// looks: central looks at the Machine, which then has its turn.
func (d *drained) looks(name string) bool {
	d.Helper()
	if _, err := d.Reconcile(d.Context(), ctrl.Request{NamespacedName: client.ObjectKey{Namespace: "tenant-a", Name: name}}); err != nil {
		d.Fatal(err)
	}
	return computev1alpha1.MigrationActive(d.machine(name).Status.Migration)
}

// waits: the Machine has no turn, and says so.
func (d *drained) waits(name string) {
	d.Helper()
	if d.looks(name) {
		d.Fatalf("%s has a turn", name)
	}
	if c := meta.FindStatusCondition(d.machine(name).Status.Conditions, computev1alpha1.ConditionMigration); c == nil || c.Reason != computev1alpha1.ReasonQueued {
		d.Fatalf("%s says %+v, want %s", name, c, computev1alpha1.ReasonQueued)
	}
}

// findsNone: the Machine has its turn and finds no place, while the others wait for theirs.
func (d *drained) findsNone(name string, others ...string) {
	d.Helper()
	if !d.looks(name) {
		d.Fatalf("%s has no turn", name)
	}
	d.now = d.now.Add(DefaultMigrationNoFitTimeout + time.Second)
	for _, o := range others {
		d.waits(o)
	}
	m := d.machine(name)
	m.Status.Migration = End(m.Status.Migration, metav1.NewTime(d.now))
	if err := d.Status().Update(d.Context(), m); err != nil {
		d.Fatal(err)
	}
	d.forgetDrain(m.UID)
}

// change changes the assignment of the Machine.
func (d *drained) change(name string, change func(*runtimev1alpha1.MachineInstance)) {
	d.Helper()
	a := &runtimev1alpha1.MachineInstance{}
	if err := d.Get(d.Context(), client.ObjectKey{Namespace: "tenant-a", Name: name + ".e1"}, a); err != nil {
		d.Fatal(err)
	}
	change(a)
	if err := d.Status().Update(d.Context(), a); err != nil {
		d.Fatal(err)
	}
}

// One Machine of a cell at a time looks for a place in another one. Of those that ask,
// who looked longest ago, or never, goes first, in whatever order they are looked at.
func TestWhoLookedLongestAgoGoesFirst(t *testing.T) {
	d := newDrained(t, "a", "b", "c")
	d.findsNone("a", "b", "c")
	d.findsNone("b", "c", "a")
	d.waits("a") // c never looked
	d.findsNone("c", "a", "b")
	for range 3 { // always in this order
		d.waits("b")
		d.findsNone("a", "b", "c")
		d.waits("c")
		d.findsNone("b", "c", "a")
		d.waits("a")
		d.findsNone("c", "a", "b")
	}
}

// One that asks no more holds nobody up.
func TestWhoAsksNoMoreHoldsNobodyUp(t *testing.T) {
	stays := func(a *runtimev1alpha1.MachineInstance) {
		meta.RemoveStatusCondition(&a.Status.Conditions, runtimev1alpha1.ConditionMigrationRequested)
	}
	for name, stops := range map[string]func(*drained){
		"its drain ended": func(d *drained) { d.change("a", stays); d.looks("a") },
		"its guest is paused": func(d *drained) {
			d.change("a", func(a *runtimev1alpha1.MachineInstance) { a.Status.State = runtimev1alpha1.InstanceStatePaused })
			d.looks("a")
		},
		"it is gone": func(d *drained) {
			if err := d.Delete(d.Context(), d.machine("a")); err != nil {
				d.Fatal(err)
			}
		},
		"nobody has looked at it for long": func(d *drained) { d.now = d.now.Add(time.Minute) },
	} {
		t.Run(name, func(t *testing.T) {
			d := newDrained(t, "a", "b", "c")
			d.findsNone("a", "b", "c")
			d.findsNone("b", "c", "a")
			d.findsNone("c", "a", "b")
			d.waits("b") // a looked longer ago
			stops(d)
			if !d.looks("b") {
				t.Error("b has no turn")
			}
		})
	}
}
