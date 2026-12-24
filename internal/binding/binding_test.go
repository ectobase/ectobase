// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package binding

import (
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

func bound(host string) *runtimev1alpha1.MachineInstance {
	return &runtimev1alpha1.MachineInstance{Spec: runtimev1alpha1.MachineInstanceSpec{HostRef: &runtimev1alpha1.HostReference{Name: host, UID: "host-uid", Generation: "x"}}}
}

func noFit(inst *runtimev1alpha1.MachineInstance, reporter string) {
	inst.Status.Host = reporter
	inst.Status.Conditions = []metav1.Condition{{Type: runtimev1alpha1.ConditionReady, Status: metav1.ConditionFalse, Reason: runtimev1alpha1.ReasonNoFit}}
}

func TestStates(t *testing.T) {
	now := metav1.Now()
	for _, tt := range []struct {
		name string
		inst *runtimev1alpha1.MachineInstance
		held bool
		want State
	}{
		{"no hostRef", &runtimev1alpha1.MachineInstance{}, false, Unbound},
		{"no hostRef, a stale hold", &runtimev1alpha1.MachineInstance{}, true, Unbound},
		{"bound", bound("a"), true, Bound},
		{"bound, nothing held yet", bound("a"), false, Bound},
		{"rejected by its host, holding", func() *runtimev1alpha1.MachineInstance { i := bound("a"); noFit(i, "a"); return i }(), true, Releasing},
		{"rejected by its host, released", func() *runtimev1alpha1.MachineInstance { i := bound("a"); noFit(i, "a"); return i }(), false, Released},
		{"NoFit reported by the previous host", func() *runtimev1alpha1.MachineInstance { i := bound("b"); noFit(i, "a"); return i }(), true, Bound},
		{"Ready=False for another reason", func() *runtimev1alpha1.MachineInstance {
			i := bound("a")
			noFit(i, "a")
			i.Status.Conditions[0].Reason = runtimev1alpha1.ReasonInsufficientCapacity
			return i
		}(), true, Bound},
		{"being deleted, holding", func() *runtimev1alpha1.MachineInstance { i := bound("a"); i.DeletionTimestamp = &now; return i }(), true, Releasing},
		{"being deleted, released", func() *runtimev1alpha1.MachineInstance { i := bound("a"); i.DeletionTimestamp = &now; return i }(), false, Released},
		// The hostwatch's forced release drops holds without NoFit or a
		// deletion: the binding stays Bound and is never rebound (§4.4).
		{"forced release of a lost host", bound("a"), false, Bound},
	} {
		if got := Of(tt.inst, tt.held).State(); got != tt.want {
			t.Errorf("%s: %s, want %s", tt.name, got, tt.want)
		}
	}
}

func TestInternalMatchesExternal(t *testing.T) {
	i := &runtimeapi.MachineInstance{Spec: runtimeapi.MachineInstanceSpec{HostRef: &runtimeapi.HostReference{Name: "a", UID: "host-uid", Generation: "x"}}}
	i.Status.Host = "a"
	i.Status.Conditions = []metav1.Condition{{Type: runtimev1alpha1.ConditionReady, Status: metav1.ConditionFalse, Reason: runtimev1alpha1.ReasonNoFit}}
	if f := OfInternal(i, true); f.State() != Releasing || f.Host != "a" || !f.Leaving() {
		t.Errorf("internal NoFit: %+v %s", f, f.State())
	}
}

func TestHolds(t *testing.T) {
	m := &metav1.ObjectMeta{Finalizers: []string{"other", runtimev1alpha1.FinalizerComputelet}}
	if !Holds(m) || Holds(&metav1.ObjectMeta{Finalizers: []string{"other"}}) {
		t.Error("Holds")
	}
}
