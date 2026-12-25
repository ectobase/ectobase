// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package lifecycle

import (
	"testing"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

// The Fence by which central decides who has a Machine says that a host is lost only if one
// is. A host that is alive, also after a reboot, runs other Machines, and only the epoch is
// cut off then.
func TestWhyCentralDecides(t *testing.T) {
	const unsure, hostLost = runtimev1alpha1.FenceReasonReleaseUnsure, runtimev1alpha1.FenceReasonHostLost
	for name, tc := range map[string]struct {
		frozen   runtimev1alpha1.FenceReason
		at       Attempt
		recovery Ending
		want     runtimev1alpha1.FenceReason
	}{
		"nobody can say where the guest is":   {want: unsure},
		"the source's host was not sure":      {frozen: unsure, want: unsure},
		"the source's host is lost":           {frozen: hostLost, want: hostLost},
		"the guest left, and the target ends": {at: Attempt{TargetRefused: "no guest"}, want: unsure},
		"the guest left for a lost host":      {at: Attempt{TargetLost: "host h2 is lost"}, want: hostLost},
		"the operator asks":                   {recovery: EndingManual, want: runtimev1alpha1.FenceReasonManual},
		"the source's cell is lost":           {recovery: EndingCellLost, want: runtimev1alpha1.FenceReasonCellLost},
	} {
		a := &runtimev1alpha1.MachineInstance{}
		a.Status.Execution = &runtimev1alpha1.InstanceExecution{FenceReason: tc.frozen}
		if got := decisionReason(a, tc.at, tc.recovery); got != tc.want {
			t.Errorf("%s: %s, want %s", name, got, tc.want)
		}
	}
}

func TestTheSourcesHostIsAlive(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := computev1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	listed := computev1alpha1.CellHost{Name: "h", UID: "h-uid", Generation: "x"}
	for name, tc := range map[string]struct {
		change func(*computev1alpha1.ComputeCell)
		want   bool
	}{
		"it is":                {func(*computev1alpha1.ComputeCell) {}, true},
		"it rebooted":          {func(c *computev1alpha1.ComputeCell) { c.Status.Hosts[0].Generation = "y" }, true},
		"it is lost":           {func(c *computev1alpha1.ComputeCell) { c.Status.Hosts[0].Lost = true }, false},
		"another has its name": {func(c *computev1alpha1.ComputeCell) { c.Status.Hosts[0].UID = "h2-uid" }, false},
		"it is gone":           {func(c *computev1alpha1.ComputeCell) { c.Status.Hosts = nil }, false},
		"its cell is another":  {func(c *computev1alpha1.ComputeCell) { c.UID = "b-uid" }, false},
		"its cell is lost": {func(c *computev1alpha1.ComputeCell) {
			meta.SetStatusCondition(&c.Status.Conditions, metav1.Condition{Type: computev1alpha1.ConditionLost, Status: metav1.ConditionTrue, Reason: "x"})
		}, false},
	} {
		cell := &computev1alpha1.ComputeCell{ObjectMeta: metav1.ObjectMeta{Name: "a", UID: "a-uid"}}
		cell.Status.Hosts = []computev1alpha1.CellHost{listed}
		tc.change(cell)
		a := &runtimev1alpha1.MachineInstance{}
		a.Spec.CellRef = &runtimev1alpha1.CellObjectReference{Name: "a", UID: "a-uid"}
		a.Status.Execution = &runtimev1alpha1.InstanceExecution{HostRef: &runtimev1alpha1.HostReference{Name: "h", UID: "h-uid", Generation: "x"}}
		r := &Reconciler{APIReader: fake.NewClientBuilder().WithScheme(scheme).WithObjects(cell).Build()}
		if got, err := r.hostAlive(t.Context(), a); err != nil || got != tc.want {
			t.Errorf("%s: %t, %v, want %t", name, got, err, tc.want)
		}
	}
}
