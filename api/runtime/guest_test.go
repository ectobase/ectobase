// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package runtime

import (
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestGuestActivation(t *testing.T) {
	for name, inst := range map[string]*MachineInstance{"execution": validExecution(), "assignment": validAssignment()} {
		t.Run(name, func(t *testing.T) {
			inst.Generation = 3
			inst.Spec.Volumes = []InstanceVolume{{Name: "data", AttachmentName: inst.Name + ".data"}}
			inst.Spec.Interfaces = []InstanceInterface{{Name: "eth0", AttachmentName: inst.Name + ".eth0"}}
			report := InstanceGuestActivation{ExecutionEpoch: 10, ObservedGeneration: 3, ObservedAt: metav1.Now(),
				Volumes: []GuestDevice{{Name: "data", GrantUID: "g", Epoch: 8}}, Interfaces: []GuestDevice{{Name: "eth0", GrantUID: "n", Epoch: 12}}}
			observed := inst.DeepCopy()
			observed.Status.GuestActivationPending = report.DeepCopy()
			if errs := observed.ValidateUpdate(t.Context(), inst); len(errs) != 0 {
				t.Fatal(errs)
			}
			for why, change := range map[string]func(*InstanceGuestActivation){
				"old execution":   func(p *InstanceGuestActivation) { p.ExecutionEpoch-- },
				"unlisted volume": func(p *InstanceGuestActivation) { p.Volumes[0].Name = "gone" },
				"unlisted card":   func(p *InstanceGuestActivation) { p.Interfaces[0].Name = "gone" },
				"empty grant":     func(p *InstanceGuestActivation) { p.Volumes[0].GrantUID = "" },
				"zero epoch":      func(p *InstanceGuestActivation) { p.Interfaces[0].Epoch = 0 },
			} {
				cur := observed.DeepCopy()
				change(cur.Status.GuestActivationPending)
				if errs := cur.ValidateUpdate(t.Context(), inst); len(errs) == 0 {
					t.Errorf("accepted %s", why)
				}
			}
			next := observed.DeepCopy()
			next.Generation++
			next.Spec.Power = PowerOff
			if errs := next.ValidateUpdate(t.Context(), observed); len(errs) != 0 {
				t.Errorf("the old report blocked a power change: %v", errs)
			}
			clear := next.DeepCopy()
			clear.Status.GuestActivationPending = nil
			if errs := clear.ValidateUpdate(t.Context(), next); len(errs) != 0 {
				t.Errorf("clearing: %v", errs)
			}
		})
	}
}
