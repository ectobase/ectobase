// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package celllifecycle

import (
	"testing"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

// The assignment ends while a live migration inside the cell has the say about the guest: the
// host does not power it off. A deleted Machine waits for nothing, so the execution goes at
// once. One that goes on elsewhere, as after an offline move, has its guest stop, and the
// migration is settled for that. A guest that left is not waited for in either case.
func TestAnEndInTheMiddleOfALiveMigration(t *testing.T) {
	phase := func(phase runtimev1alpha1.InstanceMigrationPhase, durable, started bool) func(*runtimev1alpha1.MachineInstance) {
		return func(x *runtimev1alpha1.MachineInstance) {
			x.Status.Migration.Phase, x.Status.Migration.Durable, x.Status.Migration.TransferStarted = phase, durable, started
		}
	}
	for name, tt := range map[string]struct {
		epoch int64
		is    func(*runtimev1alpha1.MachineInstance)
		// deleted, moved: the guest is to stop first if the Machine is deleted, or if it
		// goes on elsewhere.
		deleted, moved bool
		withdrawn      bool // if it goes on elsewhere
	}{
		"the source sends":            {epoch: 6, is: phase(runtimev1alpha1.InstanceMigrationRunning, false, false), moved: true, withdrawn: true},
		"the source cannot say":       {epoch: 6, is: phase(runtimev1alpha1.InstanceMigrationFailed, true, true), moved: true, withdrawn: true},
		"the source sent it":          {epoch: 6, is: phase(runtimev1alpha1.InstanceMigrationSucceeded, true, true)},
		"the source keeps it":         {epoch: 6, is: phase(runtimev1alpha1.InstanceMigrationCancelled, true, false), deleted: true, moved: true},
		"the source was not told yet": {epoch: 6, is: func(x *runtimev1alpha1.MachineInstance) { x.Spec.Migration, x.Status.Migration = nil, nil }, deleted: true, moved: true},
		"the target is not promoted":  {epoch: 7, is: func(*runtimev1alpha1.MachineInstance) {}, moved: true},
		"the target is promoted": {epoch: 7, deleted: true, moved: true, is: func(x *runtimev1alpha1.MachineInstance) {
			meta.SetStatusCondition(&x.Status.Conditions, metav1.Condition{Type: runtimev1alpha1.ConditionPromoted, Status: metav1.ConditionTrue, Reason: runtimev1alpha1.ReasonPromoted})
		}},
	} {
		for why, stops := range map[string]bool{"the Machine is deleted": tt.deleted, "the Machine goes on elsewhere": tt.moved} {
			t.Run(name+", "+why, func(t *testing.T) {
				r, _ := inCell(other(false))
				get := func(name string) *runtimev1alpha1.MachineInstance {
					t.Helper()
					o := &runtimev1alpha1.MachineInstance{}
					if err := r.Get(t.Context(), client.ObjectKey{Namespace: "ns", Name: name}, o); err != nil {
						t.Fatal(err)
					}
					return o
				}
				x, a := get(execution(tt.epoch).Name), get("web.e5")
				tt.is(x)
				x.Status.State = runtimev1alpha1.InstanceStateRunning
				if tt.epoch == 7 { // the guest arrived
					x.Spec.Role = runtimev1alpha1.RoleExecution
					a.Status.Execution.Epoch, a.Status.Execution.HostRef, a.Status.Execution.Migration = 7, x.Spec.HostRef, nil
				}
				if why == "the Machine goes on elsewhere" {
					a.Status.Delegation.Phase = runtimev1alpha1.DelegationPhaseRevoking
				}
				status := *x.Status.DeepCopy()
				if err := r.Update(t.Context(), x); err != nil {
					t.Fatal(err)
				}
				x.Status = status
				for _, o := range []client.Object{x, a} {
					if err := r.Status().Update(t.Context(), o); err != nil {
						t.Fatal(err)
					}
				}
				if why == "the Machine is deleted" {
					if err := r.Delete(t.Context(), a); err != nil {
						t.Fatal(err)
					}
				}
				for range 6 {
					pass(t, r)
				}
				x = get(x.Name)
				if off, goes := x.Spec.Power == runtimev1alpha1.PowerOff, !x.DeletionTimestamp.IsZero(); off != stops || goes == stops {
					t.Fatalf("powered off: %t, being deleted: %t; want it to stop first: %t", off, goes, stops)
				}
				if m := x.Spec.Migration; why == "the Machine goes on elsewhere" && tt.withdrawn != (m != nil && m.Withdrawn) {
					t.Fatalf("spec.migration %+v: want the order taken back: %t", m, tt.withdrawn)
				}
				if !stops {
					return
				}
				// Its host says that it has the guest for good, and that it stopped.
				if x.Status.Migration != nil && x.Status.Migration.Endpoint == "" {
					phase(runtimev1alpha1.InstanceMigrationCancelled, true, false)(x)
				}
				x.Status.State = runtimev1alpha1.InstanceStateStopped
				meta.SetStatusCondition(&x.Status.Conditions, metav1.Condition{Type: runtimev1alpha1.ConditionReady, Status: metav1.ConditionTrue, Reason: "Stopped", ObservedGeneration: x.Generation})
				if err := r.Status().Update(t.Context(), x); err != nil {
					t.Fatal(err)
				}
				for range 3 {
					pass(t, r)
				}
				if get(x.Name).DeletionTimestamp.IsZero() {
					t.Fatal("its guest has stopped, and it stays")
				}
			})
		}
	}
}
