// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package instance

import (
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

// TestNetworkConflict: a current-epoch network grant whose provider reports
// BindingConflict makes NetworkReady False, naming its interface; any other
// grant state gives no condition.
func TestNetworkConflict(t *testing.T) {
	grant := func(iface, reason string) runtimev1alpha1.NetworkAttachment {
		na := runtimev1alpha1.NetworkAttachment{Spec: runtimev1alpha1.NetworkAttachmentSpec{Interface: iface}}
		if reason != "" {
			na.Status.Conditions = []metav1.Condition{{Type: runtimev1alpha1.ConditionReady, Status: metav1.ConditionFalse, Reason: reason, Message: iface + " refused"}}
		}
		return na
	}
	if c := NetworkConflict([]runtimev1alpha1.NetworkAttachment{grant("eth0", ""), grant("eth1", runtimev1alpha1.ReasonSuperseded)}); c != nil {
		t.Errorf("NetworkConflict without a conflict = %+v, want nil", c)
	}
	c := NetworkConflict([]runtimev1alpha1.NetworkAttachment{grant("eth1", runtimev1alpha1.ReasonBindingConflict), grant("eth0", "")})
	if c == nil || c.Type != computev1alpha1.ConditionNetworkReady || c.Status != metav1.ConditionFalse ||
		c.Reason != computev1alpha1.ReasonBindingConflict || c.Message != "interface eth1: eth1 refused" {
		t.Errorf("NetworkConflict = %+v", c)
	}
}

// TestProjectStatusWithNetwork: NetworkReady is written while a conflict
// stands, and removed (left out of the owned set) once it is gone.
func TestProjectStatusWithNetwork(t *testing.T) {
	m := testMachine()
	now := metav1.NewTime(time.Date(2026, 12, 5, 10, 0, 0, 0, time.UTC))
	conflict := &metav1.Condition{Type: computev1alpha1.ConditionNetworkReady, Status: metav1.ConditionFalse,
		Reason: computev1alpha1.ReasonBindingConflict, Message: "interface eth0: refused"}

	got := ProjectStatusWith(m, nil, VolumesReady(nil), conflict, now)
	if got == nil || len(got.Status.Conditions) != 2 || *got.Status.Conditions[1].Type != computev1alpha1.ConditionNetworkReady ||
		*got.Status.Conditions[1].ObservedGeneration != m.Generation {
		t.Fatalf("ProjectStatusWith = %+v", got)
	}

	shown := m.DeepCopy()
	shown.Status.State = computev1alpha1.MachineStatePending
	meta.SetStatusCondition(&shown.Status.Conditions, metav1.Condition{Type: computev1alpha1.ConditionVolumesReady, Status: metav1.ConditionTrue,
		Reason: computev1alpha1.ReasonVolumesReady, Message: VolumesReady(nil).Message, LastTransitionTime: now})
	meta.SetStatusCondition(&shown.Status.Conditions, metav1.Condition{Type: computev1alpha1.ConditionNetworkReady, Status: metav1.ConditionFalse,
		Reason: computev1alpha1.ReasonBindingConflict, Message: conflict.Message, LastTransitionTime: now})
	if got := ProjectStatusWith(shown, nil, VolumesReady(nil), conflict, now); got != nil {
		t.Errorf("ProjectStatusWith of a Machine showing it = %+v, want nil", got)
	}
	got = ProjectStatusWith(shown, nil, VolumesReady(nil), nil, now)
	if got == nil || len(got.Status.Conditions) != 1 {
		t.Errorf("ProjectStatusWith once the conflict is gone = %+v, want NetworkReady left out", got)
	}

	advanced := shown.DeepCopy()
	advanced.Status.State, advanced.Status.Host = computev1alpha1.MachineStateRunning, "host-1"
	fenced := ProjectFenced(advanced, nil)
	if fenced == nil || len(fenced.Status.Conditions) != 2 {
		t.Errorf("ProjectFenced = %+v, want NetworkReady kept as shown", fenced)
	}
}
