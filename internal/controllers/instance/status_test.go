// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package instance

import (
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	computeac "github.com/ectobase/ectobase/client-go/applyconfigurations/compute/v1alpha1"
)

func TestProjectStatus(t *testing.T) {
	m := testMachine()
	m.ResourceVersion = "7"
	now := metav1.NewTime(time.Date(2026, 12, 5, 10, 0, 0, 0, time.UTC))
	earlier := metav1.NewTime(time.Date(2026, 12, 5, 9, 0, 0, 0, time.UTC))
	running := &runtimev1alpha1.MachineInstance{Status: runtimev1alpha1.MachineInstanceStatus{
		Host:  "host-1",
		State: runtimev1alpha1.InstanceStateRunning,
	}}
	volumesReady := VolumesReady(nil)
	inUse := VolumesReady([]VolumeIssue{{Volume: "root", Reason: computev1alpha1.ReasonVolumeInUse, Message: "Volume web-0-root is attached to Machine db"}})
	// shows is m as it looks once the projection of a running instance with
	// ready volumes landed, at transition time earlier.
	shows := func() *computev1alpha1.Machine {
		shown := m.DeepCopy()
		shown.Status = computev1alpha1.MachineStatus{
			State: computev1alpha1.MachineStateRunning, Host: "host-1", Epoch: 1,
			Conditions: []metav1.Condition{{
				Type: computev1alpha1.ConditionVolumesReady, Status: metav1.ConditionTrue, Reason: computev1alpha1.ReasonVolumesReady,
				Message: volumesReady.Message, LastTransitionTime: earlier,
			}},
		}
		return shown
	}

	t.Run("no instance yet is Pending, with every owned field written and no epoch", func(t *testing.T) {
		assertJSON(t, project(m, nil, volumesReady, nil, nil, now), `{
			"kind": "Machine",
			"apiVersion": "compute.ectobase.dev/v1alpha1",
			"metadata": {"name": "web-0", "namespace": "tenant-a", "resourceVersion": "7"},
			"status": {
				"state": "Pending", "host": "",
				"conditions": [{
					"type": "VolumesReady", "status": "True", "reason": "VolumesReady",
					"message": "every volume has its attachment",
					"observedGeneration": 0, "lastTransitionTime": "2026-12-05T10:00:00Z"
				}]
			}
		}`)
	})

	t.Run("an instance without a state is Pending", func(t *testing.T) {
		got := project(m, &runtimev1alpha1.MachineInstance{}, volumesReady, nil, nil, now)
		if got == nil || *got.Status.State != computev1alpha1.MachineStatePending {
			t.Fatalf("got %+v, want state Pending", got)
		}
	})

	t.Run("an epoch without an instance does not show what the one before did", func(t *testing.T) {
		got := project(shows(), nil, volumesReady, nil, nil, now)
		if got == nil || *got.Status.State != computev1alpha1.MachineStatePending || got.Status.Host == nil || *got.Status.Host != "" {
			t.Fatalf("got %+v, want Pending on no host", got)
		}
	})

	t.Run("projects the instance's state and host, and clears a host it no longer reports", func(t *testing.T) {
		got := project(m, running, volumesReady, nil, nil, now)
		if got == nil || *got.Status.State != computev1alpha1.MachineStateRunning || *got.Status.Host != "host-1" {
			t.Fatalf("got %+v, want Running on host-1", got)
		}
		if got.Status.Epoch != nil {
			t.Fatalf("the projection writes the epoch %d; the lifecycle controller owns it", *got.Status.Epoch)
		}
		stopped := &runtimev1alpha1.MachineInstance{Status: runtimev1alpha1.MachineInstanceStatus{State: runtimev1alpha1.InstanceStateStopped}}
		got = project(shows(), stopped, volumesReady, nil, nil, now)
		if got == nil || got.Status.Host == nil || *got.Status.Host != "" {
			t.Fatalf("got %+v, want the host written empty", got)
		}
	})

	t.Run("keeps the condition's transition time while its status holds", func(t *testing.T) {
		shown := shows()
		shown.Status.State = computev1alpha1.MachineStateStopped
		got := project(shown, running, volumesReady, nil, nil, now)
		if got == nil || !got.Status.Conditions[0].LastTransitionTime.Equal(&earlier) {
			t.Fatalf("got %+v, want lastTransitionTime %v", got, earlier)
		}
	})

	t.Run("reports a volume problem with a new transition time", func(t *testing.T) {
		got := project(shows(), running, inUse, nil, nil, now)
		if got == nil {
			t.Fatal("a changed condition was not projected")
		}
		c := got.Status.Conditions[0]
		if *c.Status != metav1.ConditionFalse || *c.Reason != computev1alpha1.ReasonVolumeInUse || !c.LastTransitionTime.Equal(&now) {
			t.Fatalf("got condition %+v, want False/VolumeInUse at %v", c, now)
		}
	})

	// Each case changes one thing the Machine shows; the projection must
	// write it back, whatever else is current.
	differs := []struct {
		name  string
		shown func(*computev1alpha1.Machine)
	}{
		{"only the state differs", func(m *computev1alpha1.Machine) { m.Status.State = computev1alpha1.MachineStateStopped }},
		{"only the host differs", func(m *computev1alpha1.Machine) { m.Status.Host = "host-2" }},
		{"only the host differs, shown empty", func(m *computev1alpha1.Machine) { m.Status.Host = "" }},
		{"only the condition's reason differs", func(m *computev1alpha1.Machine) {
			m.Status.Conditions[0].Reason = computev1alpha1.ReasonVolumeInUse
		}},
		{"only the condition's message differs", func(m *computev1alpha1.Machine) { m.Status.Conditions[0].Message = "stale" }},
		{"only the condition's observedGeneration differs", func(m *computev1alpha1.Machine) { m.Status.Conditions[0].ObservedGeneration = 3 }},
	}
	for _, tc := range differs {
		t.Run(tc.name, func(t *testing.T) {
			shown := shows()
			tc.shown(shown)
			got := project(shown, running, volumesReady, nil, nil, now)
			if got == nil {
				t.Fatal("projectStatus = nil, want the instance's status projected")
			}
			if *got.Status.State != computev1alpha1.MachineStateRunning || got.Status.Host == nil || *got.Status.Host != "host-1" || got.Status.Epoch != nil {
				t.Fatalf("got %+v, want Running on host-1 and no epoch", got.Status)
			}
			c := got.Status.Conditions[0]
			if *c.Reason != computev1alpha1.ReasonVolumesReady || *c.Message != volumesReady.Message || *c.ObservedGeneration != 0 || !c.LastTransitionTime.Equal(&earlier) {
				t.Fatalf("got condition %+v, want VolumesReady at generation 0 since %v", c, earlier)
			}
		})
	}

	t.Run("leaves an epoch it does not own alone", func(t *testing.T) {
		shown := shows()
		shown.Status.Epoch = 2
		if got := project(shown, running, volumesReady, nil, nil, now); got != nil {
			t.Fatalf("a Machine whose only change is its epoch was projected: %+v", got)
		}
	})

	t.Run("nothing when the Machine already shows it", func(t *testing.T) {
		if got := project(shows(), running, volumesReady, nil, nil, now); got != nil {
			t.Fatalf("an unchanged status was projected again: %+v", got)
		}
	})
}

// project is projectStatus with the condition of the volumes by value.
func project(m *computev1alpha1.Machine, inst *runtimev1alpha1.MachineInstance, volumes metav1.Condition, network, authorized *metav1.Condition, now metav1.Time) *computeac.MachineApplyConfiguration {
	return projectStatus(m, inst, &volumes, network, authorized, now)
}
