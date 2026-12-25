// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package computelet

import (
	"slices"
	"testing"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/fake"
)

// TestAPowerCycleKeepsALocalEphemeralDisk: a machine that is powered off keeps its disk
// staged, so it has the same one when it is powered on again. A plugin deletes a local
// ephemeral disk at the Unstage.
func TestAPowerCycleKeepsALocalEphemeralDisk(t *testing.T) {
	h := newExecution(t)
	plugin := fake.NewLocalEphemeralPlugin()
	plugin.SetBoot("boot-1")
	h.r.serveVolumes(volumesOn(h.r.journal, fakeVolumes, &countingConn{ClientConnInterface: fake.Serve(t, plugin.Register), log: h.calls}))

	h.reconcileOK(t)
	h.expectReady(t)
	first := plugin.Disks()
	if len(first) != 1 {
		t.Fatalf("the running machine has the disks %+v, want one", first)
	}
	for _, step := range []struct {
		power runtimev1alpha1.Power
		state runtimev1alpha1.InstanceState
	}{
		{runtimev1alpha1.PowerOff, runtimev1alpha1.InstanceStateStopped},
		{runtimev1alpha1.PowerOn, runtimev1alpha1.InstanceStateRunning},
	} {
		h.setInstance(t, boundInstance(anExecution, withVolumes("root"), powered(step.power)))
		h.reconcileOK(t)
		h.reconcileOK(t)
		if state := h.lastState(); state != step.state {
			t.Fatalf("after power %s the machine is %s, want %s", step.power, state, step.state)
		}
		if now := plugin.Disks(); !slices.Equal(now, first) {
			t.Fatalf("after power %s the host has the disks %+v, want the first one, %+v", step.power, now, first)
		}
	}
	h.expectCalls(t, map[string]int{updatePower: 2, unstageMethod: 0})
}
