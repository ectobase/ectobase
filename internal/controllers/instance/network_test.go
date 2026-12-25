// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package instance

import (
	"strings"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

// TestNetworkReady: a current-epoch network grant whose provider reports
// BindingConflict makes NetworkReady False, naming its interface; any other
// grant state gives no condition.
func TestNetworkReady(t *testing.T) {
	grant := func(iface, reason string) runtimev1alpha1.NetworkAttachment {
		na := runtimev1alpha1.NetworkAttachment{Spec: runtimev1alpha1.NetworkAttachmentSpec{Interface: iface}}
		if reason != "" {
			na.Status.Conditions = []metav1.Condition{{Type: runtimev1alpha1.ConditionReady, Status: metav1.ConditionFalse, Reason: reason, Message: iface + " refused"}}
		}
		return na
	}
	if c := NetworkReady([]runtimev1alpha1.NetworkAttachment{grant("eth0", ""), grant("eth1", runtimev1alpha1.ReasonSuperseded)}); c != nil {
		t.Errorf("NetworkReady without a conflict = %+v, want nil", c)
	}
	c := NetworkReady([]runtimev1alpha1.NetworkAttachment{grant("eth1", runtimev1alpha1.ReasonBindingConflict), grant("eth0", "")})
	if c == nil || c.Type != computev1alpha1.ConditionNetworkReady || c.Status != metav1.ConditionFalse ||
		c.Reason != computev1alpha1.ReasonBindingConflict || c.Message != "interface eth1: eth1 refused" {
		t.Errorf("NetworkReady = %+v", c)
	}
	noProvider := runtimev1alpha1.NetworkAttachment{Spec: runtimev1alpha1.NetworkAttachmentSpec{Interface: "eth2", PluginRef: &runtimev1alpha1.NetworkPluginReference{Name: "ghost.test", UID: "plugin-uid"}},
		Status: runtimev1alpha1.NetworkAttachmentStatus{Conditions: []metav1.Condition{{Type: runtimev1alpha1.ConditionProviderAvailable,
			Status: metav1.ConditionFalse, Reason: runtimev1alpha1.ReasonNoProvider, Message: "no networkprovider serves plugin ghost.test"}}}}
	c = NetworkReady([]runtimev1alpha1.NetworkAttachment{grant("eth0", runtimev1alpha1.ReasonGenerationEnded), grant("eth1", runtimev1alpha1.ReasonBindingConflict)})
	if c == nil || c.Status != metav1.ConditionFalse || c.Reason != runtimev1alpha1.ReasonGenerationEnded || !strings.Contains(c.Message, "interface eth0") {
		t.Errorf("an ended generation: %+v", c)
	}
	c = NetworkReady([]runtimev1alpha1.NetworkAttachment{grant("eth1", runtimev1alpha1.ReasonBindingConflict), noProvider})
	if c == nil || c.Reason != computev1alpha1.ReasonNoProvider || !strings.Contains(c.Message, "interface eth2: no networkprovider serves plugin ghost.test") {
		t.Errorf("NoProvider wins over BindingConflict: %+v", c)
	}
	unavailable := grant("eth4", runtimev1alpha1.ReasonProviderUnavailable)
	c = NetworkReady([]runtimev1alpha1.NetworkAttachment{grant("eth1", runtimev1alpha1.ReasonBindingConflict), unavailable})
	if c == nil || c.Reason != computev1alpha1.ReasonProviderUnavailable || c.Message != "interface eth4: eth4 refused" {
		t.Errorf("ProviderUnavailable wins over BindingConflict: %+v", c)
	}
	c = NetworkReady([]runtimev1alpha1.NetworkAttachment{unavailable, noProvider})
	if c == nil || c.Reason != computev1alpha1.ReasonNoProvider || strings.Contains(c.Message, "eth4") {
		t.Errorf("NoProvider wins over ProviderUnavailable: %+v", c)
	}
	// A grant of an earlier registration, which its plugin's provider refuses
	// to serve, is told once, whatever ProviderAvailable says.
	for _, available := range []metav1.ConditionStatus{metav1.ConditionTrue, metav1.ConditionFalse} {
		held := grant("eth3", runtimev1alpha1.ReasonNoProvider)
		meta.SetStatusCondition(&held.Status.Conditions, metav1.Condition{Type: runtimev1alpha1.ConditionProviderAvailable, Status: available,
			Reason: runtimev1alpha1.ReasonNoProvider, Message: "none"})
		c = NetworkReady([]runtimev1alpha1.NetworkAttachment{held})
		if c == nil || c.Status != metav1.ConditionFalse || c.Reason != computev1alpha1.ReasonNoProvider || c.Message != "interface eth3: eth3 refused" {
			t.Errorf("NetworkReady of a grant held for its registration = %+v", c)
		}
	}
}

// TestProjectStatusWithNetwork: NetworkReady is written while a conflict
// stands, and removed (left out of the owned set) once it is gone.
func TestProjectStatusWithNetwork(t *testing.T) {
	m := testMachine()
	now := metav1.NewTime(time.Date(2026, 12, 5, 10, 0, 0, 0, time.UTC))
	conflict := &metav1.Condition{Type: computev1alpha1.ConditionNetworkReady, Status: metav1.ConditionFalse,
		Reason: computev1alpha1.ReasonBindingConflict, Message: "interface eth0: refused"}

	got := ProjectStatusWith(m, nil, VolumesReady(nil), conflict, nil, now)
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
	if got := ProjectStatusWith(shown, nil, VolumesReady(nil), conflict, nil, now); got != nil {
		t.Errorf("ProjectStatusWith of a Machine showing it = %+v, want nil", got)
	}
	got = ProjectStatusWith(shown, nil, VolumesReady(nil), nil, nil, now)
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

// TestClassNotFound: interfaces without a class make NetworkReady
// False/ClassNotFound, naming each interface and its class.
func TestClassNotFound(t *testing.T) {
	c := ClassNotFound(&ClassNotFoundError{Missing: []MissingClass{{Interface: "eth0", Class: "gone"}, {Interface: "eth2", Class: "also-gone"}}})
	if c == nil || c.Type != computev1alpha1.ConditionNetworkReady || c.Status != metav1.ConditionFalse || c.Reason != computev1alpha1.ReasonClassNotFound ||
		c.Message != `interface eth0: NetworkAttachmentClass "gone" not found, and no earlier grant to copy; interface eth2: NetworkAttachmentClass "also-gone" not found, and no earlier grant to copy` {
		t.Errorf("ClassNotFound = %+v", c)
	}
}

// TestHostFencingUnavailable: an interface whose class requires host fencing
// its plugin does not declare makes NetworkReady False with a reason of its
// own, naming the class, the plugin and what to do; a missing plugin and a
// missing class come first.
func TestHostFencingUnavailable(t *testing.T) {
	unfenced := MissingClass{Interface: "eth0", Class: "bridged", Plugin: "bridge.test", Unfenced: true}
	noPlugin := MissingClass{Interface: "eth1", Class: "ghosted", Plugin: "ghost.test"}
	noClass := MissingClass{Interface: "eth2", Class: "gone"}
	for _, tc := range []struct {
		missing []MissingClass
		want    string
	}{
		{[]MissingClass{unfenced}, computev1alpha1.ReasonHostFencingUnavailable},
		{[]MissingClass{unfenced, noPlugin}, computev1alpha1.ReasonNoProvider},
		{[]MissingClass{unfenced, noPlugin, noClass}, computev1alpha1.ReasonClassNotFound},
	} {
		c := ClassNotFound(&ClassNotFoundError{Missing: tc.missing})
		if c.Status != metav1.ConditionFalse || c.Reason != tc.want {
			t.Errorf("ClassNotFound(%v) = %+v, want reason %s", tc.missing, c, tc.want)
		}
		for _, want := range []string{"interface eth0", `NetworkAttachmentClass "bridged"`, `NetworkPlugin "bridge.test" declares neither subject-fencing nor generation-fencing`, "hostFencing to NotRequired"} {
			if !strings.Contains(c.Message, want) {
				t.Errorf("message %q does not name %q", c.Message, want)
			}
		}
	}
}

// TestProjectStatusHoldingVolumes: a pass that grants nothing (a missing
// class) applies VolumesReady exactly as the Machine shows it, and leaves it
// out while the Machine shows none.
func TestProjectStatusHoldingVolumes(t *testing.T) {
	m := testMachine()
	m.Generation = 3
	now := metav1.NewTime(time.Date(2026, 12, 5, 10, 0, 0, 0, time.UTC))
	earlier := metav1.NewTime(time.Date(2026, 12, 5, 9, 0, 0, 0, time.UTC))
	missing := ClassNotFound(&ClassNotFoundError{Missing: []MissingClass{{Interface: "eth0", Class: "gone"}}})

	got := projectStatus(m, nil, nil, missing.DeepCopy(), nil, now)
	if got == nil || len(got.Status.Conditions) != 1 || *got.Status.Conditions[0].Type != computev1alpha1.ConditionNetworkReady ||
		*got.Status.Conditions[0].Reason != computev1alpha1.ReasonClassNotFound {
		t.Fatalf("projectStatus without VolumesReady on the Machine = %+v, want NetworkReady only", got)
	}

	shown := m.DeepCopy()
	inUse := metav1.Condition{Type: computev1alpha1.ConditionVolumesReady, Status: metav1.ConditionFalse, Reason: computev1alpha1.ReasonVolumeInUse,
		Message: "volume root: in use", ObservedGeneration: 2, LastTransitionTime: earlier}
	meta.SetStatusCondition(&shown.Status.Conditions, inUse)
	got = projectStatus(shown, nil, nil, missing.DeepCopy(), nil, now)
	if got == nil || len(got.Status.Conditions) != 2 {
		t.Fatalf("projectStatus = %+v, want VolumesReady and NetworkReady", got)
	}
	v := got.Status.Conditions[0]
	if *v.Type != computev1alpha1.ConditionVolumesReady || *v.Reason != inUse.Reason || *v.Message != inUse.Message ||
		*v.ObservedGeneration != 2 || !v.LastTransitionTime.Equal(&earlier) {
		t.Errorf("VolumesReady = %+v, want it as the Machine shows it", v)
	}

	shown.Status.State = computev1alpha1.MachineStatePending
	meta.SetStatusCondition(&shown.Status.Conditions, metav1.Condition{Type: computev1alpha1.ConditionNetworkReady, Status: metav1.ConditionFalse,
		Reason: computev1alpha1.ReasonClassNotFound, Message: missing.Message, ObservedGeneration: 3, LastTransitionTime: earlier})
	if got := projectStatus(shown, nil, nil, missing.DeepCopy(), nil, now); got != nil {
		t.Errorf("projectStatus of a Machine showing it = %+v, want nil", got)
	}
}

// TestProjectStatusMirrorsHostScheduled: the Machine shows its instance's
// HostScheduled, reason and message unchanged, while it is False, and not
// otherwise.
func TestProjectStatusMirrorsHostScheduled(t *testing.T) {
	m := testMachine()
	m.Generation = 4
	now := metav1.NewTime(time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC))
	inst := func(status metav1.ConditionStatus, reason, message string) *runtimev1alpha1.MachineInstance {
		return &runtimev1alpha1.MachineInstance{Status: runtimev1alpha1.MachineInstanceStatus{Conditions: []metav1.Condition{{
			Type: runtimev1alpha1.ConditionHostScheduled, Status: status, Reason: reason, Message: message, ObservedGeneration: 9}}}}
	}
	refused := inst(metav1.ConditionFalse, runtimev1alpha1.ReasonProviderIneligible, "provider VolumePool ceph-a: ProviderNotReady")

	got := ProjectStatusWith(m, refused, VolumesReady(nil), nil, nil, now)
	if got == nil || len(got.Status.Conditions) != 2 {
		t.Fatalf("projectStatus = %+v, want VolumesReady and HostScheduled", got)
	}
	c := got.Status.Conditions[1]
	if *c.Type != computev1alpha1.ConditionHostScheduled || *c.Status != metav1.ConditionFalse || *c.Reason != runtimev1alpha1.ReasonProviderIneligible ||
		*c.Message != "provider VolumePool ceph-a: ProviderNotReady" || *c.ObservedGeneration != 4 {
		t.Errorf("HostScheduled = %+v", c)
	}

	shown := m.DeepCopy()
	shown.Status.State = computev1alpha1.MachineStatePending
	for _, c := range got.Status.Conditions {
		meta.SetStatusCondition(&shown.Status.Conditions, metav1.Condition{Type: *c.Type, Status: *c.Status, Reason: *c.Reason, Message: *c.Message,
			ObservedGeneration: *c.ObservedGeneration, LastTransitionTime: now})
	}
	if got := ProjectStatusWith(shown, refused, VolumesReady(nil), nil, nil, now); got != nil {
		t.Errorf("projectStatus of a Machine showing it = %+v, want nil", got)
	}
	if got := ProjectStatusWith(shown, inst(metav1.ConditionFalse, runtimev1alpha1.ReasonNoFit, "no host fits"), VolumesReady(nil), nil, nil, now); got == nil ||
		*got.Status.Conditions[1].Reason != runtimev1alpha1.ReasonNoFit {
		t.Errorf("projectStatus once the reason changed = %+v", got)
	}
	for name, i := range map[string]*runtimev1alpha1.MachineInstance{"placed": inst(metav1.ConditionTrue, runtimev1alpha1.ReasonHostScheduled, ""), "not looked at yet": {}, "no instance": nil} {
		if got := ProjectStatusWith(shown, i, VolumesReady(nil), nil, nil, now); got == nil || len(got.Status.Conditions) != 1 {
			t.Errorf("%s: projectStatus = %+v, want HostScheduled left out", name, got)
		}
	}

	// Before it has a cell, the word is that of central's scheduler.
	noCell := &runtimev1alpha1.MachineInstance{Status: runtimev1alpha1.MachineInstanceStatus{Conditions: []metav1.Condition{{
		Type: runtimev1alpha1.ConditionScheduled, Status: metav1.ConditionFalse, Reason: runtimev1alpha1.ReasonUnschedulable, Message: "no cell fits"}}}}
	if got := ProjectStatusWith(shown, noCell, VolumesReady(nil), nil, nil, now); got == nil || len(got.Status.Conditions) != 2 ||
		*got.Status.Conditions[1].Type != computev1alpha1.ConditionHostScheduled || *got.Status.Conditions[1].Status != metav1.ConditionFalse ||
		*got.Status.Conditions[1].Reason != runtimev1alpha1.ReasonUnschedulable || *got.Status.Conditions[1].Message != "no cell fits" {
		t.Errorf("projectStatus without a cell = %+v", got)
	}
	noCell.Status.Conditions[0].Status = metav1.ConditionTrue
	if got := ProjectStatusWith(shown, noCell, VolumesReady(nil), nil, nil, now); got == nil || len(got.Status.Conditions) != 1 {
		t.Errorf("projectStatus once it has a cell = %+v, want HostScheduled left out", got)
	}

	shown.Status.State, shown.Status.Host = computev1alpha1.MachineStateRunning, "host-1"
	if got := ProjectFenced(shown, nil); got == nil || len(got.Status.Conditions) != 2 {
		t.Errorf("ProjectFenced = %+v, want HostScheduled kept as shown", got)
	}
}
