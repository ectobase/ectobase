// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package instance

import (
	"testing"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

func TestProjectStatus(t *testing.T) {
	m := testMachine()
	m.ResourceVersion = "7"
	running := &runtimev1alpha1.MachineInstance{Status: runtimev1alpha1.MachineInstanceStatus{
		Host:  "host-1",
		State: runtimev1alpha1.InstanceStateRunning,
	}}

	t.Run("no instance yet is Pending", func(t *testing.T) {
		assertJSON(t, ProjectStatus(m, 1, nil), `{
			"kind": "Machine",
			"apiVersion": "compute.ectobase.dev/v1alpha1",
			"metadata": {"name": "web-0", "namespace": "tenant-a", "resourceVersion": "7"},
			"status": {"state": "Pending", "host": "", "epoch": 1}
		}`)
	})

	t.Run("an instance without a state is Pending", func(t *testing.T) {
		got := ProjectStatus(m, 1, &runtimev1alpha1.MachineInstance{})
		if got == nil || *got.Status.State != computev1alpha1.MachineStatePending {
			t.Fatalf("got %+v, want state Pending", got)
		}
	})

	t.Run("projects the instance's state and host", func(t *testing.T) {
		assertJSON(t, ProjectStatus(m, 1, running), `{
			"kind": "Machine",
			"apiVersion": "compute.ectobase.dev/v1alpha1",
			"metadata": {"name": "web-0", "namespace": "tenant-a", "resourceVersion": "7"},
			"status": {"state": "Running", "host": "host-1", "epoch": 1}
		}`)
	})

	t.Run("clears a host the instance no longer reports", func(t *testing.T) {
		// A status apply removes nothing it leaves out, so an empty host
		// must be written explicitly.
		shown := m.DeepCopy()
		shown.Status = computev1alpha1.MachineStatus{State: computev1alpha1.MachineStateRunning, Host: "host-1", Epoch: 1}
		stopped := &runtimev1alpha1.MachineInstance{Status: runtimev1alpha1.MachineInstanceStatus{State: runtimev1alpha1.InstanceStateStopped}}
		assertJSON(t, ProjectStatus(shown, 1, stopped), `{
			"kind": "Machine",
			"apiVersion": "compute.ectobase.dev/v1alpha1",
			"metadata": {"name": "web-0", "namespace": "tenant-a", "resourceVersion": "7"},
			"status": {"state": "Stopped", "host": "", "epoch": 1}
		}`)
	})

	t.Run("writes the host even when it is empty", func(t *testing.T) {
		assertJSON(t, ProjectStatus(m, 1, &runtimev1alpha1.MachineInstance{}), `{
			"kind": "Machine",
			"apiVersion": "compute.ectobase.dev/v1alpha1",
			"metadata": {"name": "web-0", "namespace": "tenant-a", "resourceVersion": "7"},
			"status": {"state": "Pending", "host": "", "epoch": 1}
		}`)
	})

	differs := []struct {
		name   string
		status computev1alpha1.MachineStatus
	}{
		{"only the state differs", computev1alpha1.MachineStatus{State: computev1alpha1.MachineStateStopped, Host: "host-1", Epoch: 1}},
		{"only the host differs", computev1alpha1.MachineStatus{State: computev1alpha1.MachineStateRunning, Host: "host-2", Epoch: 1}},
		{"only the host differs, shown empty", computev1alpha1.MachineStatus{State: computev1alpha1.MachineStateRunning, Epoch: 1}},
		{"only the epoch differs", computev1alpha1.MachineStatus{State: computev1alpha1.MachineStateRunning, Host: "host-1", Epoch: 2}},
	}
	for _, tc := range differs {
		t.Run(tc.name, func(t *testing.T) {
			shown := m.DeepCopy()
			shown.Status = tc.status
			got := ProjectStatus(shown, 1, running)
			if got == nil {
				t.Fatal("ProjectStatus = nil, want the instance's status projected")
			}
			if *got.Status.State != computev1alpha1.MachineStateRunning || got.Status.Host == nil || *got.Status.Host != "host-1" || *got.Status.Epoch != 1 {
				t.Fatalf("got %+v, want Running on host-1 at epoch 1", got.Status)
			}
		})
	}

	t.Run("nothing when the Machine already shows it", func(t *testing.T) {
		shown := m.DeepCopy()
		shown.Status = computev1alpha1.MachineStatus{State: computev1alpha1.MachineStateRunning, Host: "host-1", Epoch: 1}
		if got := ProjectStatus(shown, 1, running); got != nil {
			t.Fatalf("an unchanged status was projected again: %+v", got)
		}
	})
}
