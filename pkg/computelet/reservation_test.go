// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package computelet

import (
	"testing"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

// TestNothingIsDoneForAReservation: an instance that only holds a place runs
// nothing and takes nothing, also if a grant of its name is there and Ready. The
// control is the same instance without its reservation.
func TestNothingIsDoneForAReservation(t *testing.T) {
	for _, reserved := range []bool{true, false} {
		inst := boundInstance(func(i *runtimev1alpha1.MachineInstance) {
			if reserved {
				i.Spec.Reservation = &runtimev1alpha1.InstanceReservation{Interfaces: []runtimev1alpha1.ReservedInterface{{Name: "eth0"}}}
			}
		})
		h := newHarness(t, inst, boundGrant())
		h.reconcileOK(t)
		calls, applied := h.calls.methods(), len(h.applied)
		if reserved && (len(calls) > 0 || applied > 0) {
			t.Errorf("a reservation: calls %v and %d writes, want none", calls, applied)
		}
		if !reserved && (h.calls.count(attachMethod) == 0 || applied == 0) {
			t.Errorf("without it: calls %v and %d writes, want its interface attached", calls, applied)
		}
	}
}
