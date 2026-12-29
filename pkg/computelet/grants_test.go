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
		ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "web.e1", UID: "ci-web"},
		Spec:       runtimev1alpha1.MachineInstanceSpec{MachineRef: runtimev1alpha1.MachineReference{Name: "web", UID: "m-web"}, Epoch: 1},
	}
	// copied is a Ready volume grant copy owned by inst, at the volume's epoch 7.
	copied := func(mutate func(*runtimev1alpha1.VolumeAttachment)) *runtimev1alpha1.VolumeAttachment {
		va := &runtimev1alpha1.VolumeAttachment{
			ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "web.e1.root",
				OwnerReferences: []metav1.OwnerReference{{Kind: "MachineInstance", Name: "web.e1", UID: "ci-web"}}},
			Spec:   runtimev1alpha1.VolumeAttachmentSpec{InstanceName: "web.e1", InstanceUID: "ci-web", Volume: "root", Epoch: 7},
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

// TestNetworkReady: a network grant copy is usable for an instance only Ready
// and not being deleted. Its epoch may be another one than the instance's.
func TestNetworkReady(t *testing.T) {
	now := metav1.Now()
	tests := []struct {
		name    string
		deleted bool
		phase   runtimev1alpha1.GrantPhase
		want    bool
	}{
		{"Ready", false, runtimev1alpha1.GrantPhaseReady, true},
		{"not Ready", false, runtimev1alpha1.GrantPhaseConstrained, false},
		{"being deleted", true, runtimev1alpha1.GrantPhaseReady, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			na := &runtimev1alpha1.NetworkAttachment{Status: runtimev1alpha1.NetworkAttachmentStatus{Phase: tc.phase}}
			if tc.deleted {
				na.DeletionTimestamp = &now
			}
			if got := networkReady(na); got != tc.want {
				t.Errorf("networkReady = %v, want %v", got, tc.want)
			}
		})
	}
}
