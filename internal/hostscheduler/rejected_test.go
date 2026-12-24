// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package hostscheduler

import (
	"reflect"
	"strings"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/sets"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

// rejectedBy is web.e1, bound to host, which its computelet rejected for want
// of room at its generation, and has let go of.
func rejectedBy(host string) runtimev1alpha1.MachineInstance {
	inst := instance("web.e1", "small", res("1", "1Gi"), host)
	inst.Generation = 2
	inst.Status.Host = host
	inst.Status.Conditions = []metav1.Condition{{
		Type: runtimev1alpha1.ConditionReady, Status: metav1.ConditionFalse, Reason: runtimev1alpha1.ReasonNoFit, ObservedGeneration: 2,
	}}
	return inst
}

// TestRejected: a copy is leaving its host once its computelet rejected it, at
// whatever generation, from the host it is bound to; holds are takeBack's.
func TestRejected(t *testing.T) {
	for _, tt := range []struct {
		name   string
		mutate func(*runtimev1alpha1.MachineInstance)
		want   bool
	}{
		{"rejected and released", func(*runtimev1alpha1.MachineInstance) {}, true},
		{"rejected, still held: the takeback waits for the hold (see takeBack)", func(i *runtimev1alpha1.MachineInstance) { i.Finalizers = []string{runtimev1alpha1.FinalizerComputelet} }, true},
		{"rejected at an older generation: the spec changed before the unbind", func(i *runtimev1alpha1.MachineInstance) { i.Generation = 3 }, true},
		{"reported by another host", func(i *runtimev1alpha1.MachineInstance) { i.Status.Host = "h-b" }, false},
		{"unbound", func(i *runtimev1alpha1.MachineInstance) { i.Spec.HostRef = nil }, false},
		{"not ready for another reason", func(i *runtimev1alpha1.MachineInstance) {
			i.Status.Conditions[0].Reason = runtimev1alpha1.ReasonInsufficientCapacity
		}, false},
	} {
		inst := rejectedBy("h-a")
		tt.mutate(&inst)
		if got := Rejected(&inst); got != tt.want {
			t.Errorf("%s: Rejected = %v, want %v", tt.name, got, tt.want)
		}
	}
}

func TestRejectedHosts(t *testing.T) {
	inst := instance("web.e1", "small", res("1", "1Gi"), "")
	if got := RejectedHosts(&inst); got.Len() != 0 {
		t.Errorf("no annotation: %v", sets.List(got))
	}
	inst.Annotations = map[string]string{runtimev1alpha1.AnnotationRejectedHosts: "h-b,h-a"}
	if got := sets.List(RejectedHosts(&inst)); !reflect.DeepEqual(got, []string{"h-a", "h-b"}) {
		t.Errorf("RejectedHosts = %v", got)
	}
}

// TestEligibleLeavesRejectedHostsOut: a host that rejected a copy tombstoned
// its ids, and never gets it again.
func TestEligibleLeavesRejectedHostsOut(t *testing.T) {
	hosts := []HostInfo{{Name: "h-a"}, {Name: "h-b"}, {Name: "h-c"}}
	inst := instance("web.e1", "small", res("1", "1Gi"), "")
	inst.Annotations = map[string]string{runtimev1alpha1.AnnotationRejectedHosts: "h-a,h-c"}
	if got := hostNames(Eligible(hosts, &inst, nil)); !reflect.DeepEqual(got, []string{"h-b"}) {
		t.Errorf("Eligible = %v, want h-b only", got)
	}
	if msg := NoFitMessage(&inst, "cell-a"); !strings.Contains(msg, "hosts h-a, h-c rejected it") || !strings.Contains(msg, "add capacity to cell cell-a, or an operator can annotate the Machine compute.ectobase.dev/recover=1") {
		t.Errorf("NoFitMessage = %q, want it to name the hosts that rejected it", msg)
	}
}
