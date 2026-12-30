// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package compute

import (
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestGuestActivation(t *testing.T) {
	m := validMachine()
	m.Generation = 3
	m.Status = MachineStatus{Epoch: 5, ExecutionEpoch: 7, DelegatedUpToEpoch: 1005}
	observed := m.DeepCopy()
	observed.Status.GuestActivationPending = &MachineGuestActivation{ExecutionEpoch: 7, ObservedGeneration: 3, ObservedAt: metav1.Now(), Volumes: []string{"data"}, Interfaces: []string{"eth0"}}
	if errs := observed.ValidateUpdate(t.Context(), m); len(errs) != 0 {
		t.Fatal(errs)
	}
	for why, change := range map[string]func(*MachineGuestActivation){
		"stale spec":      func(p *MachineGuestActivation) { p.ObservedGeneration-- },
		"other execution": func(p *MachineGuestActivation) { p.ExecutionEpoch-- },
		"unknown disk":    func(p *MachineGuestActivation) { p.Volumes[0] = "gone" },
		"unknown card":    func(p *MachineGuestActivation) { p.Interfaces[0] = "gone" },
	} {
		cur := observed.DeepCopy()
		change(cur.Status.GuestActivationPending)
		if errs := cur.ValidateUpdate(t.Context(), m); len(errs) == 0 {
			t.Errorf("accepted %s", why)
		}
	}
	next := observed.DeepCopy()
	next.Generation++
	next.Spec.Volumes = next.Spec.Volumes[:1]
	if errs := next.ValidateUpdate(t.Context(), observed); len(errs) != 0 {
		t.Errorf("removing a disk: %v", errs)
	}
	clear := next.DeepCopy()
	clear.Status.GuestActivationPending = nil
	if errs := clear.ValidateUpdate(t.Context(), next); len(errs) != 0 {
		t.Errorf("clearing: %v", errs)
	}
}
