// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package scheduler_test

import (
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/controllers/scheduler"
	"github.com/ectobase/ectobase/internal/hostscheduler"
)

// TestCentralPlacesNoMoreBesideADelegatedMachine: what the cell reports with a
// delegated Machine running leaves central exactly the room there is, however
// many of central's placements the cell has not seen yet. The Machine has
// moved: its old execution is still there, on a host that is lost.
func TestCentralPlacesNoMoreBesideADelegatedMachine(t *testing.T) {
	small := corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("1Gi")}
	three := corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("3"), corev1.ResourceMemory: resource.MustParse("3Gi")}
	inst := func(role runtimev1alpha1.Role, epoch int64, host string) runtimev1alpha1.MachineInstance {
		i := runtimev1alpha1.MachineInstance{Spec: runtimev1alpha1.MachineInstanceSpec{Role: role, Epoch: epoch,
			Class: runtimev1alpha1.InstanceClass{Name: "small", Resources: small}}}
		if role == runtimev1alpha1.RoleExecution {
			i.Spec.AssignmentRef = &runtimev1alpha1.AssignmentReference{Name: "web.e5", UID: "central-web"}
		}
		if host != "" {
			i.Spec.HostRef = &runtimev1alpha1.HostReference{Name: host, UID: "host-uid", Generation: "x"}
		}
		return i
	}
	web := inst(runtimev1alpha1.RoleAssignment, 5, "")
	web.ObjectMeta = metav1.ObjectMeta{Labels: map[string]string{runtimev1alpha1.LabelCentralUID: "central-web"}}
	web.Status.Execution = &runtimev1alpha1.InstanceExecution{Epoch: 7}

	const free = 2 // h2 has room for three, one of them web's
	hosts := []hostscheduler.HostInfo{{Name: "h2", Capacity: three, Used: small}}
	report := hostscheduler.Capacity(hosts, []runtimev1alpha1.MachineInstance{web, inst(runtimev1alpha1.RoleExecution, 6, "h1"),
		inst(runtimev1alpha1.RoleExecution, 7, "h2")}, map[string]corev1.ResourceList{"small": small})
	cell := &computev1alpha1.ComputeCell{}
	for _, c := range report {
		cell.Status.Classes = append(cell.Status.Classes, computev1alpha1.CellClassStatus{Name: c.Name, Allocatable: c.Allocatable, Allocated: c.Allocated})
	}
	for unseen := range int64(free + 2) {
		// Central has placed web and unseen more, which the cell does not have yet.
		if got, ok := scheduler.Available(cell, "small", 1+unseen); !ok || got != free-unseen {
			t.Errorf("%d placements on their way: room for %d more (%t), want %d", unseen, got, ok, free-unseen)
		}
	}
}
