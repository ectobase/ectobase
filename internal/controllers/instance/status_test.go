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
			"status": {"state": "Pending", "epoch": 1}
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

	t.Run("nothing when the Machine already shows it", func(t *testing.T) {
		shown := m.DeepCopy()
		shown.Status = computev1alpha1.MachineStatus{State: computev1alpha1.MachineStateRunning, Host: "host-1", Epoch: 1}
		if got := ProjectStatus(shown, 1, running); got != nil {
			t.Fatalf("an unchanged status was projected again: %+v", got)
		}
	})
}
