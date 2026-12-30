// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cellagent_test

import (
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

func guestAssignment() (original, copied, runs *runtimev1alpha1.MachineInstance) {
	original, _, _ = readyAssignment()
	original.Generation = 6
	copied = assignmentCopy(nil)
	copied.Spec.CellRef = original.Spec.CellRef.DeepCopy()
	host := &runtimev1alpha1.HostReference{Name: "h", UID: "uid-h", Generation: "x"}
	copied.Status.Execution.HostRef = host
	runs = execution("web.e8", "c-asg", 8)
	runs.OwnerReferences = []metav1.OwnerReference{*metav1.NewControllerRef(copied, runtimev1alpha1.SchemeGroupVersion.WithKind("MachineInstance"))}
	runs.Spec.HostRef = host.DeepCopy()
	runs.Spec.MachineRef = original.Spec.MachineRef
	runs.Spec.CellRef = original.Spec.CellRef.DeepCopy()
	runs.Spec.Volumes = []runtimev1alpha1.InstanceVolume{{Name: "disk", AttachmentName: "web.e8.disk"}}
	runs.Spec.Interfaces = []runtimev1alpha1.InstanceInterface{{Name: "eth0", AttachmentName: "web.e8.eth0"}}
	runs.Status.Host = "h"
	runs.Status.State = runtimev1alpha1.InstanceStateRunning
	runs.Status.Conditions = []metav1.Condition{{Type: runtimev1alpha1.ConditionReady, Status: metav1.ConditionTrue, ObservedGeneration: runs.Generation}}
	runs.Status.Volumes = []runtimev1alpha1.InstanceVolumeStatus{{Name: "disk", VolumeUID: "v1", Epoch: 10, Attached: true}}
	runs.Status.GuestActivationPending = &runtimev1alpha1.InstanceGuestActivation{
		ObservedGeneration: runs.Generation, ExecutionEpoch: 8, ObservedAt: metav1.NewTime(time.Now().Add(-30 * time.Second).Truncate(time.Second)),
		Volumes:    []runtimev1alpha1.GuestDevice{{Name: "disk", GrantUID: "c-disk", Epoch: 10}},
		Interfaces: []runtimev1alpha1.GuestDevice{{Name: "eth0", GrantUID: "c-eth0", Epoch: 8}},
	}
	return original, copied, runs
}

func observedCell(a, x *runtimev1alpha1.MachineInstance) client.Client {
	h := host("h")
	return fakeCell(a, x, baseDisk(), baseEth0(), &h)
}

func TestGuestActivation(t *testing.T) {
	a, copyOfA, x := guestAssignment()
	_, disk, eth := readyAssignment()
	central, cell := fakeCell(a, disk, eth), observedCell(copyOfA, x)
	read := func() *runtimev1alpha1.InstanceGuestActivation {
		t.Helper()
		deliverOnce(t, central, cell, a)
		current := &runtimev1alpha1.MachineInstance{}
		if err := central.Get(t.Context(), client.ObjectKeyFromObject(a), current); err != nil {
			t.Fatal(err)
		}
		if current.Status.State != runtimev1alpha1.InstanceStateRunning {
			t.Fatalf("expected the running execution, got %s", current.Status.State)
		}
		return current.Status.GuestActivationPending
	}
	p := read()
	at := x.Status.GuestActivationPending.ObservedAt
	if p == nil || p.ExecutionEpoch != 8 || p.ObservedGeneration != a.Generation || !p.ObservedAt.Equal(&at) ||
		len(p.Volumes) != 1 || p.Volumes[0].GrantUID != "c-disk" || len(p.Interfaces) != 1 || p.Interfaces[0].GrantUID != "c-eth0" {
		t.Fatalf("want the guest report for execution 8 at the original time, got %+v", p)
	}
	if err := cell.Get(t.Context(), client.ObjectKeyFromObject(x), x); err != nil {
		t.Fatal(err)
	}
	x.Status.GuestActivationPending = nil
	if err := cell.Status().Update(t.Context(), x); err != nil {
		t.Fatal(err)
	}
	if p = read(); p != nil {
		t.Errorf("observation remained after activation: %+v", p)
	}
}

func TestGuestActivationOnlyForTheCurrentExecution(t *testing.T) {
	type instance = runtimev1alpha1.MachineInstance
	for name, change := range map[string]func(*instance, *instance, *instance){
		"prior assignment copy":  func(_, c, x *instance) { x.OwnerReferences[0].UID = "older" },
		"other machine":          func(_, _, x *instance) { x.Spec.MachineRef.UID = "older" },
		"newer spec in the cell": func(_, _, x *instance) { x.Generation++ },
		"other host generation":  func(_, _, x *instance) { x.Spec.HostRef.Generation = "earlier" },
		"other assignment name":  func(_, _, x *instance) { x.Spec.AssignmentRef.Name = "other" },
		"unlisted disk":          func(_, _, x *instance) { x.Spec.Volumes = nil },
		"unlisted card":          func(_, _, x *instance) { x.Spec.Interfaces = nil },
		"other host at same epoch": func(a, c, _ *instance) {
			a.Status.Execution = c.Status.Execution.DeepCopy()
			a.Status.Execution.HostRef.UID = "earlier"
		},
		"older observation": func(_, _, x *instance) { x.Status.GuestActivationPending.ExecutionEpoch-- },
		"newer execution in central": func(a, c, _ *instance) {
			a.Status.Execution = c.Status.Execution.DeepCopy()
			a.Status.Execution.Epoch++
		},
		"expired": func(_, _, x *instance) {
			x.Status.GuestActivationPending.ObservedAt = metav1.NewTime(time.Now().Add(-6 * time.Minute))
		},
		"late disk":        func(_, _, x *instance) { x.Status.Volumes[0].Attached = false },
		"other volume UID": func(_, _, x *instance) { x.Status.Volumes[0].VolumeUID = "old" },
		"previous card":    func(_, _, x *instance) { x.Status.GuestActivationPending.Interfaces[0].Epoch-- },
		"volume removed":   func(a, _, _ *instance) { a.Spec.Volumes = nil },
		"stopping":         func(a, _, _ *instance) { a.Spec.Power = runtimev1alpha1.PowerOff },
		"local move": func(_, _, x *instance) {
			x.Spec.Migration = &runtimev1alpha1.InstanceMigration{TargetEndpoint: "peer", AttemptID: "move"}
		},
		"local transfer before the host hears": func(_, c, _ *instance) {
			c.Status.Execution.Migration = &runtimev1alpha1.ExecutionMigrationStatus{AttemptID: "sending", HandedOff: "peer"}
		},
		"handover": func(_, c, _ *instance) {
			c.Status.Execution.Handover = &runtimev1alpha1.ExecutionHandover{State: runtimev1alpha1.HandoverSending}
		},
		"releasing": func(_, c, _ *instance) { c.Status.Execution.Release = &runtimev1alpha1.ExecutionRelease{} },
	} {
		t.Run(name, func(t *testing.T) {
			a, copyOfA, x := guestAssignment()
			change(a, copyOfA, x)
			_, disk, eth := readyAssignment()
			central, cell := fakeCell(a, disk, eth), observedCell(copyOfA, x)
			deliverOnce(t, central, cell, a)
			current := &runtimev1alpha1.MachineInstance{}
			if err := central.Get(t.Context(), client.ObjectKeyFromObject(a), current); err != nil {
				t.Fatal(err)
			}
			if p := current.Status.GuestActivationPending; p != nil {
				t.Error("reflected an observation the current execution does not confirm")
			}
		})
	}
}

func TestGuestActivationWhileWaitingForAGrant(t *testing.T) {
	a, copyOfA, x := guestAssignment()
	_, _, eth := readyAssignment()
	central, cell := fakeCell(a, eth), observedCell(copyOfA, x)
	deliverOnce(t, central, cell, a)
	if err := central.Get(t.Context(), client.ObjectKeyFromObject(a), a); err != nil {
		t.Fatal(err)
	}
	if !meta.IsStatusConditionFalse(a.Status.Conditions, runtimev1alpha1.ConditionDelivered) {
		t.Fatal("wanted a missing grant")
	}
	if a.Status.GuestActivationPending != nil {
		t.Error("reflected an observation while waiting for the disk grant")
	}
}

func TestGuestActivationAfterHostLoss(t *testing.T) {
	for name, change := range map[string]hostOpt{
		"missing":   nil,
		"replaced":  func(h *runtimev1alpha1.Host) { h.UID = "replacement" },
		"restarted": func(h *runtimev1alpha1.Host) { h.Status.HostGeneration.Name = "y" },
		"ended":     func(h *runtimev1alpha1.Host) { h.Status.EndedHostGeneration = "x" },
		"lost":      lost(),
	} {
		t.Run(name, func(t *testing.T) {
			a, copyOfA, x := guestAssignment()
			_, disk, eth := readyAssignment()
			central := fakeCell(a, disk, eth)
			objects := []client.Object{copyOfA, x, baseDisk(), baseEth0()}
			if change != nil {
				h := host("h", change)
				objects = append(objects, &h)
			}
			deliverOnce(t, central, fakeCell(objects...), a)
			if err := central.Get(t.Context(), client.ObjectKeyFromObject(a), a); err != nil {
				t.Fatal(err)
			}
			if a.Status.GuestActivationPending != nil {
				t.Error("reflected an observation from a host that no longer runs this execution")
			}
		})
	}
}
