// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package computelet

import (
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

func TestVolumeReadyFor(t *testing.T) {
	inst := &runtimev1alpha1.MachineInstance{
		ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "web.e1", UID: "pool-web"},
		Spec:       runtimev1alpha1.MachineInstanceSpec{MachineRef: runtimev1alpha1.MachineReference{Name: "web", UID: "m-web"}, Epoch: 1},
	}
	// copied is a Ready volume grant copy owned by inst, at the volume's epoch 7.
	copied := func(mutate func(*runtimev1alpha1.VolumeAttachment)) *runtimev1alpha1.VolumeAttachment {
		va := &runtimev1alpha1.VolumeAttachment{
			ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "web.e1.root",
				OwnerReferences: []metav1.OwnerReference{{Kind: "MachineInstance", Name: "web.e1", UID: "pool-web"}}},
			Spec:   runtimev1alpha1.VolumeAttachmentSpec{InstanceName: "web.e1", InstanceUID: "test-instance-uid", Volume: "root", Epoch: 7},
			Status: runtimev1alpha1.VolumeAttachmentStatus{Phase: runtimev1alpha1.GrantPhaseReady},
		}
		if mutate != nil {
			mutate(va)
		}
		return va
	}
	tests := []struct {
		name   string
		mutate func(*runtimev1alpha1.VolumeAttachment)
		want   bool
	}{
		{"Ready for the instance, at the volume's epoch", nil, true},
		{"not Ready", func(va *runtimev1alpha1.VolumeAttachment) { va.Status.Phase = runtimev1alpha1.GrantPhaseConstrained }, false},
		{"for another instance", func(va *runtimev1alpha1.VolumeAttachment) { va.Spec.InstanceName = "web.e2" }, false},
		{"being deleted", func(va *runtimev1alpha1.VolumeAttachment) {
			ts := metav1.NewTime(time.Date(2026, 12, 5, 10, 0, 0, 0, time.UTC))
			va.DeletionTimestamp = &ts
		}, false},
		{"owned by the instance copy of an earlier incarnation", func(va *runtimev1alpha1.VolumeAttachment) {
			va.OwnerReferences[0].UID = "pool-web-earlier"
		}, false},
		{"owned by no instance", func(va *runtimev1alpha1.VolumeAttachment) { va.OwnerReferences = nil }, false},
		{"carrying only the Machine's UID label", func(va *runtimev1alpha1.VolumeAttachment) {
			va.OwnerReferences = nil
			va.Labels = map[string]string{runtimev1alpha1.LabelMachineUID: "m-web"}
		}, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := volumeReadyFor(copied(tt.mutate), inst); got != tt.want {
				t.Fatalf("volumeReadyFor = %v, want %v", got, tt.want)
			}
		})
	}
}

// TestReadyAt: a network grant copy is usable for an instance only Ready,
// not being deleted, and at the instance's epoch. The cell never labels a
// copy at another epoch for the host (G-label), so this check is the
// computelet's own, and only a unit can reach it.
func TestReadyAt(t *testing.T) {
	now := metav1.Now()
	tests := []struct {
		name    string
		deleted bool
		phase   runtimev1alpha1.GrantPhase
		epoch   int64
		want    bool
	}{
		{"Ready at the instance's epoch", false, runtimev1alpha1.GrantPhaseReady, 1, true},
		{"at another epoch", false, runtimev1alpha1.GrantPhaseReady, 2, false},
		{"not Ready", false, runtimev1alpha1.GrantPhaseConstrained, 1, false},
		{"being deleted", true, runtimev1alpha1.GrantPhaseReady, 1, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			na := &runtimev1alpha1.NetworkAttachment{}
			if tc.deleted {
				na.DeletionTimestamp = &now
			}
			if got := readyAt(na, tc.phase, tc.epoch, 1); got != tc.want {
				t.Errorf("readyAt = %v, want %v", got, tc.want)
			}
		})
	}
}
